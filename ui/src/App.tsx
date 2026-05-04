import { useCallback, useEffect, useRef, useState } from "react";
import { Action, Cluster, NodeState, byId, fetchCluster, sendAction } from "./api";
import { Events, SeenEvent } from "./Events";
import { Grid } from "./Grid";

const messages: Record<Action, (id: string, query: string) => string> = {
  start: (id) => `Started ${id}. It rejoins and clears its name with a higher incarnation.`,
  crash: (id) => `Crashed ${id}. Watch its column turn amber (suspect), then red (dead).`,
  leave: (id) => `${id} is leaving. Its column should go grey without turning amber first.`,
  isolate: (id) => `Cut ${id} off for 5 seconds. Everyone will suspect it, and it will suspect everyone.`,
  loss: (id, q) => `${id} now drops ${new URLSearchParams(q).get("percent")}% of its packets.`,
};

function converged(nodes: NodeState[]) {
  const views = nodes
    .filter((n) => n.reachable && (n.status ?? "up") === "up")
    .map((n) => (n.members ?? []).map((m) => `${m.id}:${m.state}:${m.incarnation}`).sort().join(","));
  return views.length > 0 && views.every((v) => v === views[0]);
}

export function App() {
  const [cluster, setCluster] = useState<Cluster | null>(null);
  const [failed, setFailed] = useState(false);
  const [status, setStatus] = useState<{ text: string; error: boolean } | null>(null);
  const seen = useRef(new Map<string, SeenEvent>());

  const refresh = useCallback(async () => {
    try {
      const c = await fetchCluster();
      c.nodes.sort((a, b) => byId(a.id, b.id));
      for (const n of c.nodes) {
        for (const e of n.events ?? []) seen.current.set(`${n.id}#${e.seq}`, { ...e, observer: n.id });
      }
      setCluster(c);
      setFailed(false);
    } catch {
      setFailed(true);
    }
  }, []);

  useEffect(() => {
    let timer: number;
    let stopped = false;
    const loop = async () => {
      await refresh();
      if (!stopped) timer = window.setTimeout(loop, 500);
    };
    loop();
    return () => {
      stopped = true;
      clearTimeout(timer);
    };
  }, [refresh]);

  useEffect(() => {
    if (!status) return;
    const t = window.setTimeout(() => setStatus(null), 8000);
    return () => clearTimeout(t);
  }, [status]);

  const onAction = useCallback(
    async (id: string, action: Action, query = "") => {
      setStatus({ text: `Sending ${action} to ${id}…`, error: false });
      try {
        await sendAction(id, action, query);
        setStatus({ text: messages[action](id, query), error: false });
      } catch (err) {
        setStatus({ text: `${id} refused ${action}: ${(err as Error).message}`, error: true });
      }
      refresh();
    },
    [refresh],
  );

  const events = [...seen.current.values()].sort((a, b) => b.time.localeCompare(a.time));
  for (const e of events.slice(200)) seen.current.delete(`${e.observer}#${e.seq}`);

  const nodes = cluster?.nodes ?? [];
  const up = nodes.filter((n) => n.reachable && (n.status ?? "up") === "up").length;
  const ok = converged(nodes);

  return (
    <>
      <header>
        <h1>magpie</h1>
        <span className="sub">
          {cluster ? `served by ${cluster.self} · ${up} of ${nodes.length} nodes up` : "connecting…"}
        </span>
        <span className={`badge ${failed ? "err" : ok ? "ok" : "wait"}`}>
          {failed ? "can't reach the cluster" : ok ? "converged" : "converging"}
        </span>
        <span className={`status${status?.error ? " err" : ""}`} role="status">
          {status?.text}
        </span>
      </header>
      <main>
        <section>
          <h2>Who thinks what</h2>
          <div className="scroll">
            <Grid nodes={nodes} onAction={onAction} />
          </div>
          <div className="legend">
            <span><i className="alive" />alive</span>
            <span><i className="suspect" />suspect</span>
            <span><i className="dead" />dead</span>
            <span><i className="left" />left</span>
            <span>number = incarnation</span>
          </div>
          <p className="help">
            Each row is one node's view of the cluster. When a node fails, watch its column change row by row as the
            news spreads.
          </p>
        </section>
        <section>
          <h2>Events</h2>
          <Events events={events.slice(0, 80).reverse()} />
        </section>
      </main>
    </>
  );
}
