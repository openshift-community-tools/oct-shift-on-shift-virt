import React, { FC, useState } from 'react';
import { useTranslation } from 'react-i18next';
import {
  Alert,
  Button,
  Checkbox,
  Form,
  FormGroup,
  FormHelperText,
  FormSelect,
  FormSelectOption,
  HelperText,
  HelperTextItem,
  Modal,
  ModalBody,
  ModalFooter,
  ModalHeader,
  NumberInput,
  Radio,
} from '@patternfly/react-core';
import { useK8sWatchResource } from '@openshift-console/dynamic-plugin-sdk';
import { addDataDisks } from '../../utils/api';
import { NodeRole } from '../InstallTab/types';
import { StorageClassKind, StorageProfileKind, supportsRwxBlock } from '../InstallTab/StorageStep';

const I18N = 'plugin__oct-shift-on-shift-virt';

interface Props {
  clusterName: string;
  /** Node VMs per role, as the cluster has them. */
  roleCounts: Record<NodeRole, number>;
  /** All node VMs of the cluster: a single-node cluster always restarts at once (as the orchestrator decides). */
  nodeCount: number;
  /** The VM disks' host class (spec.storageClassName). */
  vmStorageClass: string;
  onClose: () => void;
  onStarted: () => void;
}

/**
 * Day 2: add data disks (one new spec.dataDisks entry). The nodes that get
 * them restart to attach them, one at a time with a drain, or all at once.
 */
const AddDataDisksModal: FC<Props> = ({ clusterName, roleCounts, nodeCount, vmStorageClass, onClose, onStarted }) => {
  const { t } = useTranslation(I18N);
  const [storageClasses] = useK8sWatchResource<StorageClassKind[]>({
    groupVersionKind: { group: 'storage.k8s.io', version: 'v1', kind: 'StorageClass' },
    isList: true,
  });
  const [storageProfiles] = useK8sWatchResource<StorageProfileKind[]>({
    groupVersionKind: { group: 'cdi.kubevirt.io', version: 'v1beta1', kind: 'StorageProfile' },
    isList: true,
  });
  const present = (['master', 'worker', 'infra'] as NodeRole[]).filter((r) => roleCounts[r] > 0);
  const [count, setCount] = useState(1);
  const [sizeGi, setSizeGi] = useState(100);
  const [roleValue, setRoleValue] = useState<string>(roleCounts.worker > 0 ? 'worker' : 'master');
  const [storageClassName, setStorageClassName] = useState('');
  const [restartMode, setRestartMode] = useState<'rolling' | 'simultaneous'>('rolling');
  const [ack, setAck] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string>();

  const roles: NodeRole[] = roleValue === 'all' ? present : [roleValue as NodeRole];
  const nodes = roles.reduce((n, r) => n + roleCounts[r], 0);
  const single = nodeCount === 1;
  const allAtOnce = single || restartMode === 'simultaneous';
  const labels: Record<NodeRole, string> = {
    master: t('Masters ({{n}})', { n: roleCounts.master }),
    worker: t('Workers ({{n}})', { n: roleCounts.worker }),
    infra: t('Infra nodes ({{n}})', { n: roleCounts.infra }),
  };
  const diskClass = storageClassName || vmStorageClass;
  const rwx = supportsRwxBlock(Array.isArray(storageProfiles) ? storageProfiles : [], diskClass);

  const submit = async () => {
    setSubmitting(true);
    setError(undefined);
    try {
      await addDataDisks(clusterName, {
        count,
        sizeGi,
        roles,
        ...(storageClassName ? { storageClassName } : {}),
        ...(!single ? { restartMode } : {}),
      });
      onStarted();
    } catch (e) {
      const body = (e as { json?: { error?: string; message?: string } })?.json;
      setError(body?.error || body?.message || (e instanceof Error ? e.message : String(e)));
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Modal isOpen onClose={onClose} variant="medium">
      <ModalHeader title={t('Add data disks')} />
      <ModalBody>
        <Form>
          <FormGroup label={t('Disks per node')} fieldId="add-disk-count">
            <NumberInput
              id="add-disk-count"
              value={count}
              min={1}
              max={4}
              onMinus={() => setCount(Math.max(1, count - 1))}
              onPlus={() => setCount(Math.min(4, count + 1))}
              onChange={(e) => setCount(Math.min(4, Math.max(1, parseInt((e.target as HTMLInputElement).value, 10) || 1)))}
            />
          </FormGroup>
          <FormGroup label={t('Size of each disk (GiB)')} fieldId="add-disk-size">
            <NumberInput
              id="add-disk-size"
              value={sizeGi}
              min={10}
              onMinus={() => setSizeGi(Math.max(10, sizeGi - 50))}
              onPlus={() => setSizeGi(sizeGi + 50)}
              onChange={(e) => setSizeGi(Math.max(10, parseInt((e.target as HTMLInputElement).value, 10) || 10))}
            />
          </FormGroup>
          <FormGroup label={t('On which nodes')} fieldId="add-disk-roles">
            <FormSelect id="add-disk-roles" value={roleValue} onChange={(_e, v) => setRoleValue(v)}>
              {present.map((r) => (
                <FormSelectOption key={r} value={r} label={labels[r]} />
              ))}
              {present.length > 1 && <FormSelectOption key="all" value="all" label={t('All nodes')} />}
            </FormSelect>
          </FormGroup>
          <FormGroup label={t('Host storage class for the data disks')} fieldId="add-disk-class">
            <FormSelect id="add-disk-class" value={storageClassName} onChange={(_e, v) => setStorageClassName(v)}>
              <FormSelectOption key="" value="" label={t('Same as the VM disks')} />
              {(Array.isArray(storageClasses) ? storageClasses : []).map((sc) => (
                <FormSelectOption key={sc.metadata.name} value={sc.metadata.name} label={sc.metadata.name} />
              ))}
            </FormSelect>
            <FormHelperText>
              <HelperText>
                <HelperTextItem>
                  {t('New disks continue the numbering: /dev/disk/by-id/virtio-sos-data-<n> on each node.')}
                </HelperTextItem>
              </HelperText>
            </FormHelperText>
          </FormGroup>
          {rwx === false && (
            <Alert variant="warning" isInline title={t('{{sc}} has no ReadWriteMany Block support', { sc: diskClass })}>
              {t('Nodes with these disks cannot be live-migrated: a host drain or the descheduler restarts them instead.')}
            </Alert>
          )}
          {!single && (
            <FormGroup role="radiogroup" isInline label={t('Node restart')} fieldId="add-disk-restart">
              <Radio
                id="add-disk-restart-rolling"
                name="add-disk-restart"
                isChecked={restartMode === 'rolling'}
                onChange={() => {
                  setRestartMode('rolling');
                  setAck(false);
                }}
                label={t('Rolling (one node at a time)')}
                description={t('The cluster stays available.')}
              />
              <Radio
                id="add-disk-restart-simultaneous"
                name="add-disk-restart"
                isChecked={restartMode === 'simultaneous'}
                onChange={() => {
                  setRestartMode('simultaneous');
                  setAck(false);
                }}
                label={t('All nodes at once')}
                description={t('Faster; the cluster is unavailable while it restarts.')}
              />
            </FormGroup>
          )}
          <Alert variant={allAtOnce ? 'danger' : 'warning'} isInline title={t('Nodes restart to attach the disks')}>
            {allAtOnce
              ? t('The {{n}} node(s) that get disks are stopped and started together: their workloads are unavailable until they have booted again.', { n: nodes })
              : t('The {{n}} nodes that get disks are drained and restarted one at a time (about 5 minutes each).', { n: nodes })}
          </Alert>
          <Checkbox
            id="add-disk-ack"
            isChecked={ack}
            onChange={(_e, v) => setAck(v)}
            label={t('I understand that these nodes of {{cluster}} will restart', { cluster: clusterName })}
          />
          {error && <Alert variant="danger" isInline title={error} />}
        </Form>
      </ModalBody>
      <ModalFooter>
        <Button variant="primary" onClick={submit} isDisabled={!ack || submitting} isLoading={submitting}>
          {t('Add disks')}
        </Button>
        <Button variant="link" onClick={onClose}>
          {t('Cancel')}
        </Button>
      </ModalFooter>
    </Modal>
  );
};

export default AddDataDisksModal;
