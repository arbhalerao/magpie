import { useLayoutEffect, useRef, useState } from "react";
import { MemberEvent } from "./api";

export interface SeenEvent extends MemberEvent {
  observer: string;
}

function stamp(iso: string) {
  const t = new Date(iso);
  return t.toLocaleTimeString([], { hour12: false }) + "." + String(t.getMilliseconds()).padStart(3, "0");
}

export function Events({ events }: { events: SeenEvent[] }) {
  const list = useRef<HTMLOListElement>(null);
  const [following, setFollowing] = useState(true);

  useLayoutEffect(() => {
    if (following && list.current) list.current.scrollTop = list.current.scrollHeight;
  }, [events, following]);

  const onScroll = () => {
    const el = list.current;
    if (!el) return;
    setFollowing(el.scrollHeight - el.scrollTop - el.clientHeight < 24);
  };

  return (
    <div className="events">
      <ol ref={list} onScroll={onScroll}>
        {events.length === 0 && <li className="empty">nothing yet</li>}
        {events.map((e) => (
          <li key={`${e.observer}#${e.seq}`}>
            <time dateTime={e.time}>{stamp(e.time)}</time>
            {e.observer} · <span className={`ev ${e.event}`}>{e.event}</span> {e.member} #{e.incarnation}
          </li>
        ))}
      </ol>
      {!following && (
        <button type="button" className="latest" onClick={() => setFollowing(true)}>
          Jump to latest
        </button>
      )}
    </div>
  );
}
