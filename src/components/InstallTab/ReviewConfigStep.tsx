import React, { FC, useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import {
  Alert,
  CodeBlock,
  CodeBlockCode,
  Form,
  FormGroup,
  Spinner,
  TextArea,
} from '@patternfly/react-core';
import { ClusterConfig, NodeRole, effectiveDataDisks, nodeRoleCounts } from './types';
import { previewConfig } from '../../utils/api';

const I18N = 'plugin__oct-shift-on-shift-virt';

interface Props {
  config: ClusterConfig;
  onChange: (patch: Partial<ClusterConfig>) => void;
}

interface ConfigPreview {
  installConfig: string;
  agentConfig: string;
}

const ReviewConfigStep: FC<Props> = ({ config, onChange }) => {
  const { t } = useTranslation(I18N);
  const [preview, setPreview] = useState<ConfigPreview>();
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string>();

  useEffect(() => {
    setLoading(true);
    onChange({ installConfigOverrides: '', agentConfigOverrides: '' });
    previewConfig(config)
      .then((data: unknown) => {
        const p = data as ConfigPreview;
        setPreview(p);
        onChange({ installConfigOverrides: p.installConfig, agentConfigOverrides: p.agentConfig });
      })
      .catch((e) => setError(e instanceof Error ? e.message : String(e)))
      .finally(() => setLoading(false));
  }, [config.clusterName, config.baseDomain, config.network.cudnSubnet, config.topology]);

  if (loading) return <Spinner size="lg" />;
  if (error) return <Alert variant="danger" isInline title={t('Error')}>{error}</Alert>;

  return (
    <Form className="sos-form">
      <FormGroup label="install-config.yaml" fieldId="install-config">
        <TextArea
          id="install-config"
          value={config.installConfigOverrides || preview?.installConfig || ''}
          onChange={(_e, val) => onChange({ installConfigOverrides: val })}
          rows={20}
          resizeOrientation="vertical"
          style={{ fontFamily: 'monospace', fontSize: '13px' }}
        />
      </FormGroup>

      <FormGroup label="agent-config.yaml" fieldId="agent-config">
        <TextArea
          id="agent-config"
          value={config.agentConfigOverrides || preview?.agentConfig || ''}
          onChange={(_e, val) => onChange({ agentConfigOverrides: val })}
          rows={20}
          resizeOrientation="vertical"
          style={{ fontFamily: 'monospace', fontSize: '13px' }}
        />
      </FormGroup>

      {config.dataDisks.length > 0 && (
        <Alert variant="info" isInline title={t('Data disks')}>
          {effectiveDataDisks(config).map((d) => {
            const counts = nodeRoleCounts(config);
            const names: Record<NodeRole, string> = { master: t('masters'), worker: t('workers'), infra: t('infra nodes') };
            return (
              <div key={`${d.count}-${d.sizeGi}-${d.roles.join()}`}>
                {t('{{count}} x {{size}} GiB on each of the {{nodes}} ({{n}} nodes), class {{sc}}', {
                  count: d.count,
                  size: d.sizeGi,
                  nodes: d.roles.map((r) => names[r]).join(', '),
                  n: d.roles.reduce((sum, r) => sum + counts[r], 0),
                  sc: d.storageClassName || config.storageClassName,
                })}
              </div>
            );
          })}
          {config.odf.enabled && <div>{t('OpenShift Data Foundation (lean profile) is installed on them after the cluster is ready.')}</div>}
        </Alert>
      )}

      {config.clusterName && config.baseDomain && config.externalAccess.apiIP && (
        <Alert variant="info" isInline title={t('DNS Records')}>
          <CodeBlock>
            <CodeBlockCode>
              {`api.${config.clusterName}.${config.baseDomain}    A    ${config.externalAccess.apiIP}\n*.apps.${config.clusterName}.${config.baseDomain}  A    ${config.externalAccess.ingressIP}`}
            </CodeBlockCode>
          </CodeBlock>
        </Alert>
      )}
    </Form>
  );
};

export default ReviewConfigStep;
