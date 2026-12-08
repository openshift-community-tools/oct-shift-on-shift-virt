import React, { FC } from 'react';
import { useTranslation } from 'react-i18next';
import { TFunction } from 'i18next';
import { Label, Tooltip } from '@patternfly/react-core';

const I18N = 'plugin__oct-shift-on-shift-virt';

/**
 * Live power state of a nested cluster's VMs (masters, workers, bastion), as
 * the orchestrator returns it in `vms` on the cluster list and detail
 * responses. Absent when the VMs could not be read.
 */
export interface VMPower {
  total: number;
  /** Running or Migrating. */
  running: number;
  /** Counts by KubeVirt printableStatus (Running, Stopped, Starting, ...). */
  states: Record<string, number>;
}

export interface VMPowerIssue {
  label: string;
  color: 'grey' | 'orange' | 'blue' | 'red';
  text: string;
}

// NoStatus: a VM KubeVirt has not reported on yet (set by the orchestrator;
// KubeVirt's own Unknown means the VM's node is unreachable, an error here).
const STARTING = ['Starting', 'Provisioning', 'WaitingForVolumeBinding', 'WaitingForReceiver', 'NoStatus'];
const STOPPING = ['Stopping', 'Terminating'];
// Not running, but not a fault either.
const DOWN = ['Stopped', 'Paused'];
const RUNNING = ['Running', 'Migrating'];
// Anything else (ErrorUnschedulable, CrashLoopBackOff, DataVolumeError,
// Unknown, ...) is shown as a VM error.
const KNOWN = [...RUNNING, ...STARTING, ...STOPPING, ...DOWN];

const countOf = (vms: VMPower, states: string[]) =>
  states.reduce((n, s) => n + (vms.states[s] || 0), 0);

/** "Running 2, Stopped 2", for tooltips and the detail page. */
export const vmStateCounts = (vms: VMPower): string =>
  Object.entries(vms.states)
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([state, n]) => `${state} ${n}`)
    .join(', ');

/**
 * What to show next to the phase, or undefined for nothing. Only a Ready
 * cluster gets it: the phase means "installed", so Ready stays Ready while
 * its VMs are stopped. Masters keep their VMs stopped on purpose, and an
 * install shows its own progress. Nothing either when `vms` is absent
 * (unknown). `namespace` is the cluster's own (spec.namespace).
 */
export const vmPowerIssue = (
  phase: string | undefined,
  vms: VMPower | undefined,
  namespace: string | undefined,
  t: TFunction,
): VMPowerIssue | undefined => {
  if (phase !== 'Ready' || !vms) return undefined;
  // A Ready cluster always has masters and a bastion: none found is a fault.
  if (vms.total === 0) {
    return {
      label: t('No VMs'),
      color: 'red',
      text: namespace
        ? t('No VMs found in namespace {{namespace}}.', { namespace })
        : t('No VMs found for this cluster.'),
    };
  }
  if (vms.running === vms.total) return undefined;
  const { total, running } = vms;
  const known = countOf(vms, KNOWN);
  if (known < total) {
    const failing = Object.entries(vms.states)
      .filter(([s]) => !KNOWN.includes(s))
      .map(([s, n]) => `${s} ${n}`)
      .join(', ');
    return {
      label: t('VM error'),
      color: 'red',
      text: t('{{n}} of {{total}} VMs report a problem ({{states}}). Check them under Virtualization > VirtualMachines.', {
        n: total - known,
        total,
        states: failing,
      }),
    };
  }
  const starting = countOf(vms, STARTING);
  if (starting > 0) {
    return {
      label: t('Starting'),
      color: 'blue',
      text: t('{{n}} of {{total}} VMs are starting. The cluster is usable once all of them run and its nodes are Ready.', {
        n: starting,
        total,
      }),
    };
  }
  const stopping = countOf(vms, STOPPING);
  if (stopping > 0) {
    return {
      label: t('Stopping'),
      color: 'blue',
      text: t('{{n}} of {{total}} VMs are stopping.', { n: stopping, total }),
    };
  }
  if (running === 0) {
    return (vms.states.Stopped || 0) === total
      ? { label: t('Stopped'), color: 'grey', text: t('All {{total}} VMs are stopped; start them to use the cluster.', { total }) }
      : { label: t('Not running'), color: 'grey', text: t('None of the {{total}} VMs is running; start them to use the cluster.', { total }) };
  }
  return {
    label: t('Partly running ({{running}}/{{total}})', { running, total }),
    color: 'orange',
    text: t('{{running}} of {{total}} VMs are running; start the others to use the cluster.', { running, total }),
  };
};

/** The second Label next to a Ready phase, with the explanation as tooltip. */
export const VMPowerLabel: FC<{ phase?: string; vms?: VMPower; namespace?: string }> = ({
  phase,
  vms,
  namespace,
}) => {
  const { t } = useTranslation(I18N);
  const issue = vmPowerIssue(phase, vms, namespace, t);
  if (!issue || !vms) return null;
  const counts = vms.total > 0 ? ` ${t('VMs: {{counts}}', { counts: vmStateCounts(vms) })}` : '';
  return (
    <Tooltip content={`${issue.text}${counts}`}>
      <span tabIndex={0} className="sos-vm-power">
        <Label color={issue.color}>{issue.label}</Label>
      </span>
    </Tooltip>
  );
};
