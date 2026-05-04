import { Action, Member, NodeState, byId } from "./api";

interface Props {
  nodes: NodeState[];
  onAction: (id: string, action: Action, query?: string) => void;
}

function isUp(n: NodeState) {
  return n.reachable && (n.status ?? "up") === "up";
}

function note(n: NodeState) {
  if (!n.reachable) return "unreachable";
  if (n.status && n.status !== "up") return n.status;
  const notes = [];
  if (n.loss > 0) notes.push(`${Math.round(n.loss * 100)}% loss`);
  const left = (new Date(n.isolated_until).getTime() - Date.now()) / 1000;
  if (left > 0) notes.push(`isolated ${Math.ceil(left)}s`);
  return notes.join(" · ");
}

function Cell({ observer, member, self }: { observer: NodeState; member?: Member; self: boolean }) {
  if (!isUp(observer)) {
    return (
      <td className="cell">
        <span className="box down">–</span>
      </td>
    );
  }
  if (!member) {
    return (
      <td className="cell" title={`${observer.id} has never heard of this node`}>
        <span className="box unknown">·</span>
      </td>
    );
  }
  return (
    <td className="cell" title={`${observer.id} thinks ${member.id} is ${member.state} (incarnation ${member.incarnation})`}>
      <span className={`box ${member.state}${self ? " self" : ""}`}>{member.incarnation}</span>
    </td>
  );
}

function Controls({ node, onAction }: { node: NodeState; onAction: Props["onAction"] }) {
  if (!node.reachable || !node.chaos) return <td />;
  if (!isUp(node)) {
    return (
      <td className="controls">
        <button type="button" disabled={node.status === "leaving"} onClick={() => onAction(node.id, "start")}>
          Start
        </button>
      </td>
    );
  }
  const loss = Math.round(node.loss * 100);
  return (
    <td className="controls">
      <button type="button" onClick={() => onAction(node.id, "crash")}>Crash</button>{" "}
      <button type="button" onClick={() => onAction(node.id, "isolate", "?seconds=5")}>Isolate 5s</button>{" "}
      <button type="button" onClick={() => onAction(node.id, "leave")}>Leave</button>{" "}
      <select
        aria-label={`packet loss for ${node.id}`}
        value={[0, 10, 30, 50].includes(loss) ? loss : 0}
        onChange={(e) => onAction(node.id, "loss", `?percent=${e.target.value}`)}
      >
        {[0, 10, 30, 50].map((p) => (
          <option key={p} value={p}>{p}% loss</option>
        ))}
      </select>
    </td>
  );
}

export function Grid({ nodes, onAction }: Props) {
  const ids = new Set(nodes.map((n) => n.id));
  for (const n of nodes) for (const m of n.members ?? []) ids.add(m.id);
  const cols = [...ids].sort(byId);

  return (
    <table>
      <thead>
        <tr>
          <th />
          {cols.map((c) => (
            <th key={c} scope="col">{c}</th>
          ))}
          <th />
        </tr>
      </thead>
      <tbody>
        {nodes.map((n) => {
          const view = new Map((n.members ?? []).map((m) => [m.id, m]));
          return (
            <tr key={n.id}>
              <th className="row" scope="row">
                {n.id}
                <small>{note(n) || " "}</small>
              </th>
              {cols.map((c) => (
                <Cell key={c} observer={n} member={view.get(c)} self={c === n.id} />
              ))}
              <Controls node={n} onAction={onAction} />
            </tr>
          );
        })}
      </tbody>
    </table>
  );
}
