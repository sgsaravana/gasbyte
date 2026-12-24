import { useState } from "react";
import { api, type StreamSchema } from "../../api.ts";
import { Button } from "../../components/ui/button.tsx";
import { StreamPicker } from "../shared/stream-picker.tsx";
import {
  defaultStreamChoice,
  keyOf,
  streamSelectionFor,
  validateStreamChoice,
  type StreamChoice,
} from "../shared/stream-selection.ts";

export default function AddStreamsPanel(props: {
  connectionId: string;
  streams: StreamSchema[];
  onAdded: () => Promise<void>;
  onClose: () => void;
  onError: (message: string) => void;
}) {
  const [choices, setChoices] = useState<Record<string, StreamChoice>>(() => {
    const next: Record<string, StreamChoice> = {};
    for (const stream of props.streams) next[keyOf(stream)] = defaultStreamChoice(stream);
    return next;
  });
  const [busy, setBusy] = useState(false);
  const selected = Object.values(choices).filter((choice) => choice.enabled).length;
  const enabledStreams = props.streams.filter((stream) => choices[keyOf(stream)]?.enabled);
  const formErrors = [
    ...(selected === 0 ? ["Select at least one stream."] : []),
    ...enabledStreams.flatMap((stream) =>
      validateStreamChoice(stream, choices[keyOf(stream)]!).map((message) => `${keyOf(stream)}: ${message}`),
    ),
  ];

  const submit = async () => {
    setBusy(true);
    try {
      if (formErrors.length > 0) throw new Error(formErrors.join(" "));
      const streams = props.streams
        .filter((stream) => choices[keyOf(stream)]?.enabled)
        .map((stream) => streamSelectionFor(stream, choices[keyOf(stream)]!, { selected: true }));
      if (streams.length === 0) throw new Error("select at least one stream");
      await api(`/connections/${props.connectionId}/streams`, {
        method: "POST",
        body: JSON.stringify({ streams }),
      });
      await props.onAdded();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="card">
      <div className="section-head">
        <h3>Add streams</h3>
        <Button type="button" variant="ghost" onClick={props.onClose}>
          Cancel
        </Button>
      </div>
      {props.streams.length === 0 ? (
        <p className="muted small">Every stream in the refreshed source catalog is already configured.</p>
      ) : (
        <>
          <p className="muted small">
            Select tables to add and optionally choose or rename columns before adding. The list is
            refreshed from the source when you open this panel.
          </p>
          <StreamPicker
            streams={props.streams}
            choices={choices}
            setChoices={setChoices}
            busy={busy}
            previewConnectionId={props.connectionId}
          />
          {formErrors.length > 0 ? (
            <div className="error small">
              <p>Fix the following before adding streams:</p>
              <ul className="ml-4 list-disc">
                {formErrors.map((message) => (
                  <li key={message}>{message}</li>
                ))}
              </ul>
            </div>
          ) : null}
          <div className="row">
            <Button variant="default" disabled={busy || formErrors.length > 0} onClick={() => void submit()}>
              Add {selected} stream{selected === 1 ? "" : "s"}
            </Button>
          </div>
        </>
      )}
    </div>
  );
}
