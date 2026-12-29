import { useEffect, useMemo, useRef, useState } from "react";
import { ChevronDown, Columns3, Trash2 } from "lucide-react";
import { api, type StreamConfigRow, type StreamTransformationBinding } from "../../api.ts";
import { PrimaryKeyPicker } from "../../components/primary-key-picker.tsx";
import { SelectField } from "../../components/select-field.tsx";
import { Button } from "../../components/ui/button.tsx";
import { Input } from "../../components/ui/input.tsx";
import { Switch } from "../../components/ui/switch.tsx";
import { TableCell, TableRow } from "../../components/ui/table.tsx";
import { DELETE_MODES, READ_MODES, WRITE_MODES, modeLabel } from "../../stream-modes.ts";
import { stableJson } from "../../lib/stable-json.ts";
import {
  columnRenamesForSelection,
  normalizeSelectedFields,
  splitFields,
  validateColumnMapping,
  validateStreamSettings,
} from "../../stream-validation.ts";
import { ColumnConfigDialog } from "../shared/column-config-dialog.tsx";
import { flattenPk, type ColumnSelection } from "../shared/stream-selection.ts";
import { streamDraftKey, type StreamDraft } from "./stream-drafts.ts";

export default function StreamEditorRow(props: {
  connectionId: string;
  row: StreamConfigRow;
  canRemove: boolean;
  savingAll: boolean;
  selectionCommand: { selected: boolean; nonce: number } | null;
  supportedReadModes: string[];
  discoveredPrimaryKey: string[][];
  onDraftChange: (key: string, draft: StreamDraft | null) => void;
  onSaved: () => Promise<void>;
  onError: (message: string) => void;
}) {
  const { row } = props;
  const fields = useMemo(() => Object.keys(row.schema.properties ?? {}), [row.schema]);
  const initialPk = row.primary_keys.join(",") || flattenPk(props.discoveredPrimaryKey);
  const [selected, setSelected] = useState(row.selected);
  const [read, setRead] = useState(row.read_mode);
  const [write, setWrite] = useState(row.write_mode);
  const [cursor, setCursor] = useState(row.cursor_field ?? "");
  const [pk, setPk] = useState(initialPk);
  const [selectedColumns, setSelectedColumns] = useState<string[] | null>(row.selected_fields);
  const [columnNames, setColumnNames] = useState<Record<string, string>>(() =>
    Object.fromEntries(fields.map((field) => [field, row.column_renames?.[field] ?? field])),
  );
  const [columnsOpen, setColumnsOpen] = useState(false);
  const [hashedFields, setHashedFields] = useState(row.hashed_fields.join(","));
  const [deleteMode, setDeleteMode] = useState(row.delete_mode);
  const [transformation, setTransformation] = useState<StreamTransformationBinding | null>(
    row.transformation ?? null,
  );
  const [busy, setBusy] = useState(false);
  const [saveError, setSaveError] = useState<string | null>(null);
  const [confirmRemove, setConfirmRemove] = useState(false);
  const appliedSelectionNonce = useRef(props.selectionCommand?.nonce ?? 0);

  useEffect(() => {
    const command = props.selectionCommand;
    if (!command || command.nonce === appliedSelectionNonce.current) return;
    appliedSelectionNonce.current = command.nonce;
    setSelected(command.selected);
  }, [props.selectionCommand]);

  const readModes =
    props.supportedReadModes.length > 0
      ? props.supportedReadModes.includes(read)
        ? props.supportedReadModes
        : [read, ...props.supportedReadModes]
      : READ_MODES.map((mode) => mode.value);
  const requiredFields = useMemo(() => {
    const required = new Set([...splitFields(pk), cursor.trim()].filter(Boolean));
    return fields.filter((field) => required.has(field));
  }, [fields, pk, cursor]);
  const selectedColumnsForSync = useMemo(() => {
    const chosen = selectedColumns === null ? fields : fields.filter((field) => selectedColumns.includes(field));
    return fields.filter((field) => chosen.includes(field) || requiredFields.includes(field));
  }, [fields, selectedColumns, requiredFields]);
  const columnRenames = useMemo(
    () => columnRenamesForSelection(fields, selectedColumnsForSync, columnNames),
    [fields, selectedColumnsForSync, columnNames],
  );
  const mappingErrors = validateColumnMapping({
    fields,
    selected: selectedColumnsForSync,
    names: columnNames,
    required: requiredFields,
  });
  const settingsErrors = validateStreamSettings({
    read,
    write,
    cursor,
    pk,
    supportedReadModes: props.supportedReadModes,
    fields,
  });
  const errors = [...settingsErrors, ...mappingErrors];

  const draftKey = streamDraftKey(row.namespace, row.stream);
  const selectedFields =
    selectedColumnsForSync.length === fields.length ? null : selectedColumnsForSync;
  const body = useMemo(
    () => ({
      selected,
      read,
      write,
      cursor: cursor || null,
      primaryKeys: splitFields(pk),
      selectedFields,
      columnRenames,
      hashedFields: hashedFields
        .split(",")
        .map((field) => field.trim())
        .filter(Boolean),
      deleteMode,
      transformation,
    }),
    [
      selected,
      read,
      write,
      cursor,
      pk,
      selectedFields,
      columnRenames,
      hashedFields,
      deleteMode,
      transformation,
    ],
  );
  const initialSelected =
    row.selected_fields === null ? fields : fields.filter((field) => row.selected_fields!.includes(field));
  const initialRenames = columnRenamesForSelection(fields, initialSelected, row.column_renames ?? {});
  const dirty =
    stableJson(body) !==
    stableJson({
      selected: row.selected,
      read: row.read_mode,
      write: row.write_mode,
      cursor: row.cursor_field ?? null,
      primaryKeys: row.primary_keys.length > 0 ? row.primary_keys : splitFields(initialPk),
      selectedFields: normalizeSelectedFields(row.selected_fields, fields),
      columnRenames: initialRenames,
      hashedFields: row.hashed_fields,
      deleteMode: row.delete_mode,
      transformation: row.transformation ?? null,
    });

  useEffect(() => {
    props.onDraftChange(
      draftKey,
      dirty ? { namespace: row.namespace, stream: row.stream, body, errors } : null,
    );
  }, [draftKey, dirty, body, errors, row.namespace, row.stream, props.onDraftChange]);

  const save = async (selection?: ColumnSelection): Promise<boolean> => {
    const nextSelectedFields = selection ? selection.selectedFields : selectedFields;
    const nextColumnRenames = selection ? selection.columnRenames : columnRenames;
    const nextMappingErrors = selection
      ? validateColumnMapping({
          fields,
          selected: nextSelectedFields ?? fields,
          names: Object.fromEntries(fields.map((field) => [field, nextColumnRenames[field] ?? field])),
          required: requiredFields,
        })
      : mappingErrors;
    if (settingsErrors.length > 0 || nextMappingErrors.length > 0) {
      setSaveError([...settingsErrors, ...nextMappingErrors].join(" "));
      return false;
    }
    setSaveError(null);
    setBusy(true);
    try {
      const result = await api<{ stream: StreamConfigRow; transformation: StreamTransformationBinding | null }>(
        `/connections/${props.connectionId}/streams/${encodeURIComponent(row.namespace)}/${encodeURIComponent(row.stream)}`,
        {
          method: "PATCH",
          body: JSON.stringify({
            ...body,
            selectedFields: nextSelectedFields,
            columnRenames: nextColumnRenames,
            transformation: selection ? (selection.transformation ?? null) : transformation,
          }),
        },
      );
      if (selection) {
        setSelectedColumns(selection.selectedFields);
        setColumnNames(
          Object.fromEntries(fields.map((field) => [field, selection.columnRenames[field] ?? field])),
        );
        setTransformation(result.transformation ?? selection.transformation ?? null);
      } else {
        setTransformation(result.transformation ?? transformation);
      }
      setSaveError(null);
      props.onDraftChange(draftKey, null);
      await props.onSaved();
      return true;
    } catch (caught) {
      const message = caught instanceof Error ? caught.message : String(caught);
      setSaveError(message);
      props.onError(message);
      return false;
    } finally {
      setBusy(false);
    }
  };

  const saveColumns = async (selection: ColumnSelection): Promise<void> => {
    if (await save(selection)) {
      setColumnsOpen(false);
    }
  };

  const remove = async () => {
    setBusy(true);
    try {
      await api(
        `/connections/${props.connectionId}/streams/${encodeURIComponent(row.namespace)}/${encodeURIComponent(row.stream)}`,
        { method: "DELETE" },
      );
      await props.onSaved();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  };

  return (
    <>
    <TableRow>
      <TableCell>
        <Switch
          checked={selected}
          onCheckedChange={setSelected}
          disabled={busy}
          aria-label={`Sync ${row.namespace}.${row.stream}`}
        />
      </TableCell>
      <TableCell>
        {row.namespace}.{row.stream}
      </TableCell>
      <TableCell>
        <SelectField
          value={read}
          onValueChange={(value) => setRead(value as StreamConfigRow["read_mode"])}
          className="min-w-[140px]"
          options={readModes.map((mode) => ({ value: mode, label: modeLabel(READ_MODES, mode) }))}
        />
      </TableCell>
      <TableCell>
        <SelectField
          value={write}
          onValueChange={(value) => setWrite(value as StreamConfigRow["write_mode"])}
          className="min-w-[170px]"
          options={WRITE_MODES.map((mode) => ({ value: mode.value, label: mode.label }))}
        />
      </TableCell>
      <TableCell>
        <SelectField
          value={cursor}
          onValueChange={setCursor}
          placeholder="None"
          className="min-w-[130px]"
          options={fields.map((field) => ({ value: field, label: field }))}
        />
      </TableCell>
      <TableCell>
        <PrimaryKeyPicker value={pk} fields={fields} onChange={setPk} />
      </TableCell>
      <TableCell>
        <Button
          variant="outline"
          size="sm"
          className="min-w-[155px] justify-between gap-2"
          title="Advanced column configuration"
          aria-label={`Advanced column configuration for ${row.namespace}.${row.stream}`}
          aria-expanded={columnsOpen}
          onClick={() => setColumnsOpen((open) => !open)}
          disabled={busy}
        >
          <span className="flex min-w-0 items-center gap-2">
            <Columns3 className="h-4 w-4 shrink-0" />
            <span className="truncate">
              {selectedColumnsForSync.length === fields.length
                ? `All ${fields.length} columns`
                : `${selectedColumnsForSync.length} of ${fields.length} columns`}
            </span>
          </span>
          <ChevronDown className={`h-4 w-4 shrink-0 transition-transform ${columnsOpen ? "rotate-180" : ""}`} />
        </Button>
        {transformation ? (
          <div className="mt-1 text-[11px] text-muted-foreground">Transformation: {transformation.mode}</div>
        ) : null}
      </TableCell>
      <TableCell>
        <Input
          value={hashedFields}
          placeholder="none"
          onChange={(event) => setHashedFields(event.target.value)}
        />
      </TableCell>
      <TableCell>
        <SelectField
          value={deleteMode}
          onValueChange={(value) => setDeleteMode(value as StreamConfigRow["delete_mode"])}
          className="min-w-[130px]"
          options={DELETE_MODES.map((mode) => ({ value: mode.value, label: mode.label }))}
        />
      </TableCell>
      <TableCell className="whitespace-nowrap">
        <div className="flex flex-nowrap items-center gap-1">
          <Button size="sm" disabled={busy || props.savingAll || !dirty || errors.length > 0} onClick={() => void save()}>
            Save
          </Button>
          <Button
            variant="ghost"
            size="icon"
            aria-label={`Remove ${row.namespace}.${row.stream}`}
            title={props.canRemove ? "Remove stream" : "A connection needs at least one stream"}
            disabled={busy || props.savingAll || !props.canRemove}
            onClick={() => setConfirmRemove(true)}
          >
            <Trash2 className="h-4 w-4" />
          </Button>
        </div>
      </TableCell>
    </TableRow>
    {columnsOpen ? (
      <ColumnConfigDialog
        namespace={row.namespace}
        stream={row.stream}
        jsonSchema={row.schema}
        selectedFields={selectedColumns}
        columnRenames={columnRenames}
        transformation={transformation}
        preview={{
          connectionId: props.connectionId,
          read,
          write,
          cursor: cursor || null,
          primaryKeys: splitFields(pk),
          hashedFields: hashedFields
            .split(",")
            .map((field) => field.trim())
            .filter(Boolean),
        }}
        requiredFields={requiredFields}
        busy={busy || props.savingAll}
        applyDisabled={settingsErrors.length > 0}
        applyLabel="Save columns"
        footerNote="Column changes save with this stream."
        saveError={saveError}
        onClose={() => setColumnsOpen(false)}
        onApply={(selection) => void saveColumns(selection)}
      />
    ) : null}
    {errors.length > 0 ? (
      <TableRow>
        <TableCell colSpan={10}>
          <p className="error small">{errors.join(" ")}</p>
        </TableCell>
      </TableRow>
    ) : null}
    {saveError ? (
      <TableRow>
        <TableCell colSpan={10}>
          <p className="error small" role="alert">
            Failed to save {row.namespace}.{row.stream}: {saveError}
          </p>
        </TableCell>
      </TableRow>
    ) : null}
    {confirmRemove ? (
      <TableRow>
        <TableCell colSpan={10}>
          <div className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-destructive/30 bg-destructive/10 p-3 text-sm">
            <span>
              Remove <strong>{row.namespace}.{row.stream}</strong> from this connection? Checkpoints,
              CDC status, and quality checks for the stream are deleted. Destination tables and
              transform models stay.
            </span>
            <div className="row gap-2">
              <Button variant="outline" size="sm" disabled={busy} onClick={() => setConfirmRemove(false)}>
                Cancel
              </Button>
              <Button variant="destructive" size="sm" disabled={busy} onClick={() => void remove()}>
                Remove stream
              </Button>
            </div>
          </div>
        </TableCell>
      </TableRow>
    ) : null}
    </>
  );
}
