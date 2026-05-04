export type State = "alive" | "suspect" | "dead" | "left";
export type Status = "up" | "crashed" | "leaving" | "left";
export type Action = "start" | "crash" | "leave" | "isolate" | "loss";

export interface Member {
  id: string;
  addr: string;
  state: State;
  incarnation: number;
  changed_at: string;
}

export interface MemberEvent {
  seq: number;
  time: string;
  event: string;
  member: string;
  incarnation: number;
}

export interface NodeState {
  id: string;
  reachable: boolean;
  status?: Status;
  chaos: boolean;
  loss: number;
  isolated_until: string;
  members: Member[] | null;
  events: MemberEvent[] | null;
}

export interface Cluster {
  self: string;
  nodes: NodeState[];
}

export async function fetchCluster(): Promise<Cluster> {
  const res = await fetch("/api/cluster", { cache: "no-store" });
  if (!res.ok) throw new Error(await res.text());
  return res.json();
}

export async function sendAction(id: string, action: Action, query = ""): Promise<void> {
  const res = await fetch(`/api/nodes/${id}/chaos/${action}${query}`, { method: "POST" });
  if (!res.ok) throw new Error((await res.text()).trim() || String(res.status));
}

export const byId = (a: string, b: string) => a.localeCompare(b, undefined, { numeric: true });
