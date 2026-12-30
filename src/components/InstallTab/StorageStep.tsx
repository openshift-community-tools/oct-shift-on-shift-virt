import React, { FC } from 'react';
import { useTranslation } from 'react-i18next';
import { virtProductName } from '../../utils/distribution';
import {
  Alert,
  Checkbox,
  Form,
  FormGroup,
  FormHelperText,
  FormSection,
  FormSelect,
  FormSelectOption,
  HelperText,
  HelperTextItem,
  NumberInput,
  Spinner,
} from '@patternfly/react-core';
import { K8sResourceCommon, useK8sWatchResource } from '@openshift-console/dynamic-plugin-sdk';
import {
  ClusterConfig,
  DataDiskSet,
  NestedStorageConfig,
  NodeRole,
  ODF_MIN_CPU,
  ODF_MIN_MEMORY_GI,
  dataDiskGi,
  defaultDataDiskRoles,
  effectiveDataDisks,
  nodeRoleCounts,
  odfCapacity,
  odfRoles,
} from './types';
import { isOKD } from '../../utils/distribution';

const I18N = 'plugin__oct-shift-on-shift-virt';

// Mirrors the orchestrator (storage.go): OpenShift Virtualization imports its
// boot-source images into the nested cluster, all on host storage.
export const VIRT_BOOT_SOURCES_GI = 180;
// Per-cluster fixed disks: bastion root (32) plus the install ISO copies.
const BASTION_DISK_GI = 32;
const ISO_PER_NODE_GI = 8;
const ISO_BLOCK_GI = 5;

export type StorageProfileKind = K8sResourceCommon & {
  status?: { claimPropertySets?: Array<{ accessModes?: string[]; volumeMode?: string }> };
};

/**
 * Mirrors the orchestrator (finding F25): nested RWX, and so live migration
 * of nested VMs, needs the host class to support RWX Block. undefined = the
 * host profile is not visible, so nothing can be said.
 */
export function supportsRwxBlock(profiles: StorageProfileKind[], sc: string): boolean | undefined {
  const p = profiles.find((x) => x.metadata?.name === sc);
  if (!p?.status?.claimPropertySets) return undefined;
  return p.status.claimPropertySets.some(
    (c) => c.volumeMode === 'Block' && (c.accessModes || []).includes('ReadWriteMany'),
  );
}

export type StorageClassKind = K8sResourceCommon & {
  metadata: { name: string; annotations?: Record<string, string> };
};

export function isDefault(sc: StorageClassKind): boolean {
  return sc.metadata?.annotations?.['storageclass.kubernetes.io/is-default-class'] === 'true';
}

export function isDefaultVirt(sc: StorageClassKind): boolean {
  return sc.metadata?.annotations?.['storageclass.kubevirt.io/is-default-virt-class'] === 'true';
}

/** Same rule as the orchestrator: default virt class, else cluster default. */
export function preferredInfraClass(list: StorageClassKind[]): string {
  return (list.find(isDefaultVirt) || list.find(isDefault))?.metadata?.name || '';
}

/** Host storage the VMs themselves need, in GiB. */
export function vmDiskGi(config: ClusterConfig): number {
  const nodes = config.nodeNames.length || config.masters.count;
  const disks =
    config.masters.count * config.masters.diskGi +
    (config.topology === 'compact' ? 0 : config.workers.count * config.workers.diskGi) +
    (config.topology === 'custom' ? config.infra.count * config.infra.diskGi : 0);
  return disks + BASTION_DISK_GI + nodes * ISO_PER_NODE_GI + ISO_BLOCK_GI;
}

interface Props {
  config: ClusterConfig;
  onChange: (patch: Partial<ClusterConfig>) => void;
}

const StorageStep: FC<Props> = ({ config, onChange }) => {
  const { t } = useTranslation(I18N);

  const [storageClasses, loaded, error] = useK8sWatchResource<StorageClassKind[]>({
    groupVersionKind: { group: 'storage.k8s.io', version: 'v1', kind: 'StorageClass' },
    isList: true,
  });

  const [storageProfiles] = useK8sWatchResource<StorageProfileKind[]>({
    groupVersionKind: { group: 'cdi.kubevirt.io', version: 'v1beta1', kind: 'StorageProfile' },
    isList: true,
  });

  const scList = Array.isArray(storageClasses) ? storageClasses : [];

  if (!loaded) return <Spinner size="lg" />;

  const storageOn = config.storage.enabled || config.virtualization.enabled;
  const setStorage = (patch: Partial<NestedStorageConfig>) =>
    onChange({ storage: { ...config.storage, ...patch } });
  // Pre-select the host class when nested storage is first turned on, so the
  // wizard shows exactly what the orchestrator would otherwise pick.
  const enableStorage = (patch: Partial<ClusterConfig>) => {
    const infra = config.storage.infraStorageClassName || preferredInfraClass(scList);
    onChange({ ...patch, storage: { ...config.storage, ...patch.storage, infraStorageClassName: infra } });
  };

  const infraClass = config.storage.infraStorageClassName || preferredInfraClass(scList);
  const rwxBlock = supportsRwxBlock(Array.isArray(storageProfiles) ? storageProfiles : [], infraClass);

  const allowance = config.storage.allowanceGi > 0 ? config.storage.allowanceGi : 100;
  const vmGi = vmDiskGi(config);
  const virtGi = config.virtualization.enabled ? VIRT_BOOT_SOURCES_GI : 0;
  const disksGi = dataDiskGi(config);
  const totalGi = vmGi + disksGi + (storageOn ? allowance + virtGi : 0);

  // Data disks: the wizard manages one entry (day-2 additions append more).
  const roleCounts = nodeRoleCounts(config);
  const dataOn = config.dataDisks.length > 0;
  // The stored entry keeps the user's choice: empty roles until they pick
  // one, so the default (workers, else masters) follows a later topology
  // change; "All nodes" is every role, narrowed to the present ones on deploy.
  const rawDisks: DataDiskSet = config.dataDisks[0] || { count: 1, sizeGi: 100, roles: [], storageClassName: '' };
  const disks: DataDiskSet = effectiveDataDisks(config)[0] || { ...rawDisks, roles: defaultDataDiskRoles(config) };
  const setDisks = (patch: Partial<DataDiskSet>) => onChange({ dataDisks: [{ ...rawDisks, ...patch }] });
  const presentRoles = (['master', 'worker', 'infra'] as NodeRole[]).filter((r) => roleCounts[r] > 0);
  const roleValue =
    presentRoles.length > 1 && presentRoles.every((r) => disks.roles.includes(r)) ? 'all' : disks.roles[0];
  const roleLabels: Record<NodeRole, string> = {
    master: t('Masters ({{n}})', { n: roleCounts.master }),
    worker: t('Workers ({{n}})', { n: roleCounts.worker }),
    infra: t('Infra nodes ({{n}})', { n: roleCounts.infra }),
  };
  const nodesWithDisks = disks.roles.reduce((n, r) => n + roleCounts[r], 0);
  const odf = odfCapacity(config);
  const diskClass = disks.storageClassName || config.storageClassName;
  const diskRwx = diskClass
    ? supportsRwxBlock(Array.isArray(storageProfiles) ? storageProfiles : [], diskClass)
    : undefined;

  const scOptions = scList.map((sc) => {
    const name = sc.metadata?.name || '';
    const tags = [isDefault(sc) && t('default'), isDefaultVirt(sc) && t('default for virtualization')].filter(
      Boolean,
    );
    const suffix = tags.length ? ` (${tags.join(', ')})` : '';
    return <FormSelectOption key={name} value={name} label={`${name}${suffix}`} />;
  });

  return (
    <Form className="sos-form">
      {error && (
        <Alert variant="warning" isInline title={t('Error loading storage classes')}>
          {String(error)}
        </Alert>
      )}
      <FormGroup label={t('Storage Class')} isRequired fieldId="storage-class">
        <FormSelect
          id="storage-class"
          value={config.storageClassName}
          onChange={(_e, val) => onChange({ storageClassName: val })}
        >
          <FormSelectOption key="" value="" label={t('Select a storage class')} isDisabled />
          {scOptions}
        </FormSelect>
        <FormHelperText>
          <HelperText>
            <HelperTextItem>{t('Holds the VM disks of the nested cluster.')}</HelperTextItem>
          </HelperText>
        </FormHelperText>
      </FormGroup>

      <FormSection title={t('Nested cluster storage')}>
        <Checkbox
          id="nested-storage"
          label={t('Persistent storage for the nested cluster')}
          description={t(
            'Installs the KubeVirt CSI driver: the nested cluster gets a default StorageClass (kubevirt-csi) whose volumes are carved from a host StorageClass and attached to the nested nodes.',
          )}
          isChecked={storageOn}
          isDisabled={config.virtualization.enabled}
          onChange={(_e, checked) =>
            checked ? enableStorage({ storage: { ...config.storage, enabled: true } }) : setStorage({ enabled: false })
          }
        />
        <Checkbox
          id="nested-virtualization"
          label={t('{{virt}} in the nested cluster', { virt: virtProductName(config.distribution) })}
          description={t(
            'Also installs {{virt}} and configures it to use nested storage, so the nested cluster can run virtual machines. Includes nested storage.',
            { virt: virtProductName(config.distribution) },
          )}
          isChecked={config.virtualization.enabled}
          onChange={(_e, checked) =>
            checked
              ? enableStorage({ virtualization: { enabled: true }, storage: { ...config.storage, enabled: true } })
              : onChange({ virtualization: { enabled: false } })
          }
        />

        {storageOn && (
          <>
            <FormGroup label={t('Host storage class for nested volumes')} fieldId="infra-storage-class">
              <FormSelect
                id="infra-storage-class"
                value={config.storage.infraStorageClassName}
                onChange={(_e, val) => setStorage({ infraStorageClassName: val })}
              >
                <FormSelectOption key="" value="" label={t('Host default')} />
                {scOptions}
              </FormSelect>
              <FormHelperText>
                <HelperText>
                  <HelperTextItem>
                    {t(
                      'The only host class the nested cluster may use. Choose one that supports block volumes; with ReadWriteMany it also allows live migration of nested VMs.',
                    )}
                  </HelperTextItem>
                </HelperText>
              </FormHelperText>
            </FormGroup>
            <FormGroup label={t('Storage allowance for nested volumes (GiB)')} fieldId="storage-allowance">
              <NumberInput
                id="storage-allowance"
                value={config.storage.allowanceGi}
                min={1}
                onMinus={() => setStorage({ allowanceGi: Math.max(1, allowance - 10) })}
                onPlus={() => setStorage({ allowanceGi: allowance + 10 })}
                onChange={(e) => {
                  const v = parseInt((e.target as HTMLInputElement).value, 10);
                  setStorage({ allowanceGi: Number.isNaN(v) ? 0 : v });
                }}
                unit="GiB"
              />
              <FormHelperText>
                <HelperText>
                  <HelperTextItem>
                    {t('Total size of the PersistentVolumeClaims nested users can create.')}
                  </HelperTextItem>
                </HelperText>
              </FormHelperText>
            </FormGroup>
          </>
        )}

        {storageOn && rwxBlock === false && (
          <Alert
            variant={config.virtualization.enabled ? 'warning' : 'info'}
            isInline
            title={t('{{sc}} has no ReadWriteMany Block support', { sc: infraClass })}
          >
            {config.virtualization.enabled
              ? t(
                  'Nested volumes will be ReadWriteOnce only, so virtual machines inside the nested cluster cannot be live-migrated. Choose a class that supports ReadWriteMany Block if you need that.',
                )
              : t('Nested volumes will be ReadWriteOnce only (Block or Filesystem).')}
          </Alert>
        )}

        {config.virtualization.enabled && (
          <Alert variant="warning" isInline title={t('{{virt}} needs a lot of storage', { virt: virtProductName(config.distribution) })}>
            {t(
              'It downloads about {{gi}} GiB of operating system boot images into the nested cluster as soon as it is installed, on top of the allowance above. Size the nested nodes for the virtual machines you plan to run as well.',
              { gi: VIRT_BOOT_SOURCES_GI },
            )}
          </Alert>
        )}
      </FormSection>

      <FormSection title={t('Disks for your own storage system')}>
        <Checkbox
          id="data-disks"
          label={t('Data disks on the nodes')}
          description={t(
            'Blank disks attached to the nested nodes, for a storage system you install there, such as ODF, Rook or Portworx. Shift-on-Shift puts nothing on them. Works with or without the nested storage above.',
          )}
          isChecked={dataOn}
          onChange={(_e, checked) =>
            onChange({ dataDisks: checked ? [rawDisks] : [], ...(checked ? {} : { odf: { enabled: false } }) })
          }
        />
        {dataOn && (
          <>
            <FormGroup label={t('Disks per node')} fieldId="data-disk-count">
              <NumberInput
                id="data-disk-count"
                value={disks.count}
                min={1}
                max={4}
                onMinus={() => setDisks({ count: Math.max(1, disks.count - 1) })}
                onPlus={() => setDisks({ count: Math.min(4, disks.count + 1) })}
                onChange={(e) => {
                  const v = parseInt((e.target as HTMLInputElement).value, 10);
                  setDisks({ count: Number.isNaN(v) ? 1 : Math.min(4, Math.max(1, v)) });
                }}
              />
            </FormGroup>
            <FormGroup label={t('Size of each disk (GiB)')} fieldId="data-disk-size">
              <NumberInput
                id="data-disk-size"
                value={disks.sizeGi}
                min={10}
                onMinus={() => setDisks({ sizeGi: Math.max(10, disks.sizeGi - 50) })}
                onPlus={() => setDisks({ sizeGi: disks.sizeGi + 50 })}
                onChange={(e) => {
                  const v = parseInt((e.target as HTMLInputElement).value, 10);
                  setDisks({ sizeGi: Number.isNaN(v) ? 10 : Math.max(10, v) });
                }}
              />
            </FormGroup>
            <FormGroup label={t('On which nodes')} fieldId="data-disk-roles">
              <FormSelect
                id="data-disk-roles"
                value={roleValue}
                onChange={(_e, val) => setDisks({ roles: val === 'all' ? ['master', 'worker', 'infra'] : [val as NodeRole] })}
              >
                {presentRoles.map((r) => (
                  <FormSelectOption key={r} value={r} label={roleLabels[r]} />
                ))}
                {presentRoles.length > 1 && <FormSelectOption key="all" value="all" label={t('All nodes')} />}
              </FormSelect>
            </FormGroup>
            <FormGroup label={t('Host storage class for the data disks')} fieldId="data-disk-class">
              <FormSelect
                id="data-disk-class"
                value={disks.storageClassName}
                onChange={(_e, val) => setDisks({ storageClassName: val })}
              >
                <FormSelectOption key="" value="" label={t('Same as the VM disks')} />
                {scOptions}
              </FormSelect>
              <FormHelperText>
                <HelperText>
                  <HelperTextItem>
                    {t(
                      'Each node sees them as /dev/disk/by-id/virtio-sos-data-1, -2, ... (vendor 0x1af4). Nested storage volumes are SCSI disks: point your storage system at these paths or that vendor so it never takes them.',
                    )}
                  </HelperTextItem>
                </HelperText>
              </FormHelperText>
            </FormGroup>
            {diskRwx === false && (
              <Alert variant="warning" isInline title={t('{{sc}} has no ReadWriteMany Block support', { sc: diskClass })}>
                {t(
                  'Nodes with these disks cannot be live-migrated: a host drain or the descheduler restarts them instead.',
                )}
              </Alert>
            )}
            {nodesWithDisks > 0 && nodesWithDisks < 3 && !config.odf.enabled && (
              <Alert variant="info" isInline title={t('ODF needs at least 3 nodes with data disks')}>
                {t('Other storage systems may run with fewer; check their requirements.')}
              </Alert>
            )}
            <Checkbox
              id="odf"
              label={t('Install OpenShift Data Foundation on these disks')}
              description={
                isOKD(config.distribution)
                  ? t('ODF comes from the Red Hat catalog, so it is for OpenShift clusters; on OKD, install Rook on the data disks yourself.')
                  : t(
                      'Installs the Local Storage Operator and ODF (lean profile) in the nested cluster, and makes every data disk an OSD. Takes about 30-45 minutes after the install.',
                    )
              }
              isDisabled={isOKD(config.distribution)}
              isChecked={config.odf.enabled && !isOKD(config.distribution)}
              onChange={(_e, checked) => onChange({ odf: { enabled: checked } })}
            />
            {config.odf.enabled && odf.nodes < 3 && (
              <Alert variant="danger" isInline title={t('ODF needs data disks on at least 3 nodes it can run on')}>
                {t('ODF runs on the {{roles}}; {{n}} of them get data disks here.', {
                  roles: odfRoles(config)
                    .map((r) => roleLabels[r])
                    .join(', '),
                  n: odf.nodes,
                })}
              </Alert>
            )}
            {config.odf.enabled && odf.nodes >= 3 && (odf.cpu < ODF_MIN_CPU || odf.memoryGi < ODF_MIN_MEMORY_GI) && (
              <Alert variant="warning" isInline title={t('Small for ODF')}>
                {t(
                  'ODF (lean profile) needs at least {{cpu}} vCPU and {{mem}} GiB of memory in total on its nodes, on top of what OpenShift uses; these have {{haveCpu}} vCPU and {{haveMem}} GiB. Give the nodes more on the VM Sizing step.',
                  { cpu: ODF_MIN_CPU, mem: ODF_MIN_MEMORY_GI, haveCpu: odf.cpu, haveMem: odf.memoryGi },
                )}
              </Alert>
            )}
          </>
        )}
      </FormSection>

      <Alert
        variant={storageOn || dataOn ? 'info' : 'custom'}
        isInline
        title={t('Host storage needed: about {{gi}} GiB', { gi: totalGi })}
      >
        <div>{t('VM disks, bastion and install media: {{gi}} GiB', { gi: vmGi })}</div>
        {disksGi > 0 && <div>{t('Data disks: {{gi}} GiB', { gi: disksGi })}</div>}
        {storageOn && <div>{t('Nested volumes: {{gi}} GiB', { gi: allowance })}</div>}
        {virtGi > 0 && <div>{t('Virtualization boot images: {{gi}} GiB', { gi: virtGi })}</div>}
        {storageOn && (
          <div>
            {t(
              'A storage quota of this size is set on the cluster namespace, so the nested cluster cannot use more than this.',
            )}
          </div>
        )}
      </Alert>
    </Form>
  );
};

export default StorageStep;
