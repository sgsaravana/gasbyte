import { DELETE_MODES, READ_MODES, WRITE_MODES } from "../../stream-modes.ts";

export function ModeGuide({ includeDelete = false }: { includeDelete?: boolean }) {
  const sections = [
    { title: "Read modes", options: READ_MODES },
    { title: "Write modes", options: WRITE_MODES },
    ...(includeDelete ? [{ title: "Delete modes", options: DELETE_MODES }] : []),
  ];

  return (
    <div className="mode-guide">
      <div className="mode-guide-intro">
        <h4>Stream mode guide</h4>
        <p className="muted small">
          Read mode controls how data leaves the source. Write mode controls how it lands in the destination.
          Available read modes depend on the source connector.
        </p>
      </div>
      {sections.map((section) => (
        <section key={section.title}>
          <h5>{section.title}</h5>
          <dl>
            {section.options.map((option) => (
              <div key={option.value}>
                <dt>{option.label}</dt>
                <dd>{option.description}</dd>
              </div>
            ))}
          </dl>
        </section>
      ))}
      <section>
        <h5>Cursor and primary key</h5>
        <dl>
          <div>
            <dt>Cursor</dt>
            <dd>The column used by incremental reads to remember the last processed value.</dd>
          </div>
          <div>
            <dt>Primary key</dt>
            <dd>Select one or more columns used to identify rows for dedupe, upsert, and delete handling.</dd>
          </div>
        </dl>
      </section>
    </div>
  );
}
