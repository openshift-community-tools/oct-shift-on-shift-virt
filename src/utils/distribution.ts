/**
 * What a nested cluster runs: OpenShift (the default, empty) or OKD, the
 * community distribution (no Red Hat pull secret needed). Mirrors the
 * orchestrator's release.Distribution.
 */
export type Distribution = '' | 'OKD';

export const isOKD = (d?: string): boolean => d === 'OKD';

/** "OpenShift" or "OKD", for labels such as "OKD 5.0". */
export const productName = (d?: string): string => (isOKD(d) ? 'OKD' : 'OpenShift');

/** What "Add virtualization" installs in a nested cluster of this distribution. */
export const virtProductName = (d?: string): string =>
  isOKD(d) ? 'KubeVirt (community HyperConverged)' : 'OpenShift Virtualization';
