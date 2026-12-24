import { Fragment, useMemo, useState } from "react";
import { ChevronDown, Columns3, Search } from "lucide-react";
import type { StreamSchema } from "../../api.ts";
import { PrimaryKeyPicker } from "../../components/primary-key-picker.tsx";
import { SelectField } from "../../components/select-field.tsx";
import { Button } from "../../components/ui/button.tsx";
import { Checkbox } from "../../components/ui/checkbox.tsx";
import { Input } from "../../components/ui/input.tsx";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "../../components/ui/table.tsx";
import { READ_MODES, WRITE_MODES, modeLabel } from "../../stream-modes.ts";
import { splitFields } from "../../stream-validation.ts";
import { ColumnConfigDialog } from "./column-config-dialog.tsx";
import { ModeGuide } from "./mode-guide.tsx";
import {
  keyOf,
  requiredColumnsForChoice,
  streamColumnState,
  validateStreamChoice,
  type StreamChoice,
} from "./stream-selection.ts";

export function StreamPicker(props: {
  streams: StreamSchema[];
  choices: Record<string, StreamChoice>;
  setChoices: (update: (previous: Record<string, StreamChoice>) => Record<string, StreamChoice>) => void;
  busy?: boolean;
  columnFooterNote?: string;
  previewConnectionId?: string;
  previewSourceId?: string;
}) {
  const [columnDialogKey, setColumnDialogKey] = useState<string | null>(null);
  const [query, setQuery] = useState("");
  const visibleStreams = useMemo(() => {
    const needle = query.trim().toLowerCase();
    if (!needle) return props.streams;
    return props.streams.filter((stream) => {
      const key = keyOf(stream);
      return [stream.name, stream.namespace, key, stream.jsonSchema.title].some((text) =>
        text?.toLowerCase().includes(needle),
      );
    });
  }, [props.streams, query]);
  const update = (key: string, patch: Partial<StreamChoice>) => {
    props.setChoices((previous) => {
      const current = previous[key]!;
      const next = { ...current, ...patch };
      // CDC replays the recent log on each bounded run, so the destination must dedupe by key.
      if (patch.read === "cdc" && current.read !== "cdc" && next.write === "append") {
        next.write = "append_deduped";
      }
      return { ...previous, [key]: next };
    });
  };
  const allSelected =
    visibleStreams.length > 0 &&
    visibleStreams.every((stream) => props.choices[keyOf(stream)]?.enabled);
  const toggleAll = (checked: boolean) => {
    props.setChoices((previous) => {
      const next = { ...previous };
      for (const stream of visibleStreams) {
        const key = keyOf(stream);
        next[key] = { ...next[key]!, enabled: checked };
      }
      return next;
    });
  };
  const columnStream = columnDialogKey
    ? props.streams.find((stream) => keyOf(stream) === columnDialogKey)
    : undefined;
  const columnChoice = columnDialogKey ? props.choices[columnDialogKey] : undefined;
  return (
    <div className="stream-picker">
      <div className="relative max-w-sm">
        <Search className="pointer-events-none absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground" />
        <Input
          value={query}
          onChange={(event) => setQuery(event.target.value)}
          placeholder="Search streams"
          aria-label="Search streams"
          className="pl-9"
        />
      </div>
      <div className="streams">
        <Table wrapperClassName="overflow-visible">
          <TableHeader>
            <TableRow>
              <TableHead>
                <Checkbox checked={allSelected} onCheckedChange={(checked) => toggleAll(checked === true)} />
              </TableHead>
              <TableHead>Stream</TableHead>
              <TableHead>Read</TableHead>
              <TableHead>Write</TableHead>
              <TableHead>Cursor</TableHead>
              <TableHead>Primary key</TableHead>
              <TableHead>Columns</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {visibleStreams.length === 0 ? (
              <TableRow>
                <TableCell colSpan={7} className="py-8 text-center text-muted-foreground">
                  No streams match "{query.trim()}".
                </TableCell>
              </TableRow>
            ) : null}
            {visibleStreams.map((stream) => {
              const key = keyOf(stream);
              const choice = props.choices[key]!;
              const columns = streamColumnState(stream, choice);
              const errors = choice.enabled ? validateStreamChoice(stream, choice) : [];
              return (
                <Fragment key={key}>
                  <TableRow>
                  <TableCell>
                    <Checkbox checked={choice.enabled} onCheckedChange={(checked) => update(key, { enabled: checked === true })} />
                  </TableCell>
                  <TableCell>
                    {stream.jsonSchema.title && stream.jsonSchema.title !== stream.name ? (
                      <div className="flex min-w-0 flex-col">
                        <span className="font-medium">{stream.jsonSchema.title}</span>
                        <span className="text-xs text-muted-foreground">{key}</span>
                      </div>
                    ) : (
                      key
                    )}
                  </TableCell>
                  <TableCell>
                    <SelectField
                      value={choice.read}
                      onValueChange={(value) => update(key, { read: value })}
                      className="min-w-[140px]"
                      options={stream.supportedReadModes.map((mode) => ({
                        value: mode,
                        label: modeLabel(READ_MODES, mode),
                      }))}
                    />
                  </TableCell>
                  <TableCell>
                    <SelectField
                      value={choice.write}
                      onValueChange={(value) => update(key, { write: value })}
                      className="min-w-[170px]"
                      options={WRITE_MODES.map((mode) => ({ value: mode.value, label: mode.label }))}
                    />
                  </TableCell>
                  <TableCell>
                    <SelectField
                      value={choice.cursor}
                      onValueChange={(value) => update(key, { cursor: value })}
                      placeholder="None"
                      className="min-w-[130px]"
                      options={stream.cursorFields.map((field) => ({ value: field, label: field }))}
                    />
                  </TableCell>
                  <TableCell>
                    <PrimaryKeyPicker
                      value={choice.pk}
                      fields={Object.keys(stream.jsonSchema.properties ?? {})}
                      onChange={(value) => update(key, { pk: value })}
                    />
                  </TableCell>
                  <TableCell>
                    <Button
                      type="button"
                      variant="outline"
                      size="sm"
                      className="min-w-[155px] justify-between gap-2"
                      title="Advanced column configuration"
                      aria-label={`Advanced column configuration for ${key}`}
                      disabled={props.busy}
                      onClick={() => setColumnDialogKey(key)}
                    >
                      <span className="flex min-w-0 items-center gap-2">
                        <Columns3 className="h-4 w-4 shrink-0" />
                        <span className="truncate">
                          {columns.selectedFields === null
                            ? `All ${columns.fields.length} columns`
                            : `${columns.selectedFields.length} of ${columns.fields.length} columns`}
                        </span>
                      </span>
                      <ChevronDown className="h-4 w-4 shrink-0" />
                    </Button>
                  </TableCell>
                </TableRow>
                {errors.length > 0 ? (
                  <TableRow>
                    <TableCell colSpan={7}>
                      <p className="error small">{errors.join(" ")}</p>
                    </TableCell>
                  </TableRow>
                ) : null}
                </Fragment>
              );
            })}
          </TableBody>
        </Table>
      </div>
      {columnStream && columnChoice && columnDialogKey ? (
        <ColumnConfigDialog
          key={columnDialogKey}
          namespace={columnStream.namespace}
          stream={columnStream.name}
          jsonSchema={columnStream.jsonSchema}
          selectedFields={columnChoice.selectedFields}
          columnRenames={columnChoice.columnRenames}
          transformation={columnChoice.transformation ?? null}
          preview={
            props.previewConnectionId || props.previewSourceId
              ? {
                  ...(props.previewConnectionId ? { connectionId: props.previewConnectionId } : {}),
                  ...(props.previewSourceId ? { sourceId: props.previewSourceId } : {}),
                  read: columnChoice.read,
                  write: columnChoice.write,
                  cursor: columnChoice.cursor || null,
                  primaryKeys: splitFields(columnChoice.pk),
                  hashedFields: [],
                }
              : undefined
          }
          requiredFields={requiredColumnsForChoice(columnChoice)}
          busy={props.busy}
          applyLabel="Apply columns"
          footerNote={props.columnFooterNote ?? "Column settings apply when you add the stream."}
          onClose={() => setColumnDialogKey(null)}
          onApply={(selection) => {
            update(columnDialogKey, {
              selectedFields: selection.selectedFields,
              columnRenames: selection.columnRenames,
              transformation: selection.transformation ?? null,
            });
            setColumnDialogKey(null);
          }}
        />
      ) : null}
      <ModeGuide />
    </div>
  );
}
