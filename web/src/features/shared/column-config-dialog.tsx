import { useEffect, useMemo, useState } from "react";
import { createPortal } from "react-dom";
import { ArrowRight, Columns3, RotateCcw, X } from "lucide-react";
import {
  api,
  type PayloadTransform,
  type PayloadTransformMode,
  type StreamConfigRow,
  type StreamTransformationBinding,
} from "../../api.ts";
import { SelectField } from "../../components/select-field.tsx";
import { Button } from "../../components/ui/button.tsx";
import { Checkbox } from "../../components/ui/checkbox.tsx";
import { Input } from "../../components/ui/input.tsx";
import { columnRenamesForSelection, validateColumnMapping } from "../../stream-validation.ts";
import type { ColumnSelection } from "./stream-selection.ts";

export function ColumnConfigDialog(props: {
  namespace: string;
  stream: string;
  jsonSchema: StreamConfigRow["schema"];
  selectedFields: string[] | null;
  columnRenames: Record<string, string>;
  transformation?: StreamTransformationBinding | null;
  requiredFields: string[];
  busy?: boolean;
  applyDisabled?: boolean;
  applyLabel: string;
  footerNote: string;
  onClose: () => void;
  onApply: (selection: ColumnSelection) => void;
}) {
  const fields = useMemo(() => Object.keys(props.jsonSchema.properties ?? {}), [props.jsonSchema]);
  const [selectedColumns, setSelectedColumns] = useState<string[] | null>(props.selectedFields);
  const [columnNames, setColumnNames] = useState<Record<string, string>>(() =>
    Object.fromEntries(fields.map((field) => [field, props.columnRenames[field] ?? field])),
  );
  const [transformations, setTransformations] = useState<PayloadTransform[]>([]);
  const [transformLoadError, setTransformLoadError] = useState<string | null>(null);
  const [transformId, setTransformId] = useState(props.transformation?.transformId ?? "");
  const [transformMode, setTransformMode] = useState<PayloadTransformMode>(
    props.transformation?.mode ?? "batch",
  );
  const [attributeMapping, setAttributeMapping] = useState<Record<string, string>>(
    props.transformation?.mapping ?? {},
  );
  const [batchSize, setBatchSize] = useState(String(props.transformation?.batchSize ?? 100));
  const [maxBytes, setMaxBytes] = useState(String(props.transformation?.maxBytes ?? 1_048_576));
  const [concurrency, setConcurrency] = useState(String(props.transformation?.concurrency ?? 4));

  useEffect(() => {
    let alive = true;
    api<{ transformations: PayloadTransform[] }>("/transformations")
      .then((response) => {
        if (alive) setTransformations(response.transformations);
      })
      .catch((caught) => {
        if (alive) setTransformLoadError(caught instanceof Error ? caught.message : String(caught));
      });
    return () => {
      alive = false;
    };
  }, []);
  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent): void => {
      if (event.key === "Escape") props.onClose();
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [props.onClose]);

  const requiredFields = useMemo(() => {
    const required = new Set(props.requiredFields);
    return fields.filter((field) => required.has(field));
  }, [fields, props.requiredFields]);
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
  const renamedCount = Object.keys(columnRenames).length;
  const destinationColumns = useMemo(
    () => selectedColumnsForSync.map((field) => columnNames[field]?.trim() || field),
    [selectedColumnsForSync, columnNames],
  );
  const selectedTransform = transformations.find((entry) => entry.id === transformId);
  const transformationError = useMemo(() => {
    if (transformLoadError) return transformLoadError;
    if (!transformId) return null;
    if (!selectedTransform) return "Loading transformation…";
    for (const attribute of selectedTransform.attributes) {
      const column = attributeMapping[attribute];
      if (!column) return `Map attribute "${attribute}" to a destination column`;
      if (!destinationColumns.includes(column)) {
        return `Column "${column}" for "${attribute}" is not selected or was renamed`;
      }
    }
    const columns = selectedTransform.attributes.map((attribute) => attributeMapping[attribute]);
    if (new Set(columns).size !== columns.length) {
      return "Two attributes map to the same destination column";
    }
    if (transformMode === "batch") {
      const rows = Number(batchSize);
      if (!Number.isInteger(rows) || rows < 1 || rows > 5000) return "Batch size must be 1-5000";
      const bytes = Number(maxBytes);
      if (!Number.isInteger(bytes) || bytes < 256 || bytes > 5_000_000) {
        return "Max bytes must be 256-5000000";
      }
    }
    if (transformMode === "row_parallel") {
      const limit = Number(concurrency);
      if (!Number.isInteger(limit) || limit < 1 || limit > 64) return "Concurrency must be 1-64";
    }
    return null;
  }, [
    attributeMapping,
    batchSize,
    concurrency,
    destinationColumns,
    maxBytes,
    selectedTransform,
    transformId,
    transformLoadError,
    transformMode,
  ]);
  const chooseTransform = (nextId: string): void => {
    setTransformId(nextId);
    const definition = transformations.find((entry) => entry.id === nextId);
    if (!definition) {
      setAttributeMapping({});
      return;
    }
    const next: Record<string, string> = {};
    for (const attribute of definition.attributes) {
      const current = attributeMapping[attribute];
      next[attribute] =
        current && destinationColumns.includes(current)
          ? current
          : destinationColumns.includes(attribute)
            ? attribute
            : "";
    }
    setAttributeMapping(next);
  };

  const toggleColumn = (field: string, checked: boolean): void => {
    const next = new Set(selectedColumnsForSync);
    if (checked) next.add(field);
    else next.delete(field);
    const columns = fields.filter((entry) => next.has(entry));
    setSelectedColumns(columns.length === fields.length ? null : columns);
  };
  const resetColumnNames = (): void => {
    setColumnNames(Object.fromEntries(fields.map((field) => [field, field])));
  };
  const apply = (): void => {
    if (props.applyDisabled || mappingErrors.length > 0 || transformationError) return;
    let transformation: StreamTransformationBinding | null = null;
    if (transformId && selectedTransform) {
      transformation = {
        transformId,
        mode: transformMode,
        mapping: Object.fromEntries(
          selectedTransform.attributes.map((attribute) => [attribute, attributeMapping[attribute]!]),
        ),
        batchSize: Number(batchSize) || 100,
        maxBytes: Number(maxBytes) || 1_048_576,
        concurrency: Number(concurrency) || 4,
      };
    }
    props.onApply({
      selectedFields: selectedColumnsForSync.length === fields.length ? null : selectedColumnsForSync,
      columnRenames,
      transformation,
    });
  };

  return createPortal(
    <div
      className="fixed inset-0 z-50 flex items-center justify-center p-4"
      role="presentation"
      onMouseDown={(event) => {
        if (event.target === event.currentTarget) props.onClose();
      }}
    >
      <div className="absolute inset-0 bg-black/40" aria-hidden="true" />
      <div
        role="dialog"
        aria-modal="true"
        aria-label={`Advanced column configuration for ${props.namespace}.${props.stream}`}
        className="relative z-10 flex max-h-[85vh] w-full max-w-3xl flex-col overflow-hidden rounded-xl border bg-card shadow-2xl"
      >
        <div className="flex items-start justify-between gap-4 border-b p-5">
          <div className="min-w-0">
            <div className="flex items-center gap-2 text-base font-semibold">
              <Columns3 className="h-4 w-4 text-muted-foreground" />
              Advanced column configuration
            </div>
            <p className="mt-1 text-xs leading-5 text-muted-foreground">
              {props.namespace}.{props.stream} · choose the source columns to sync. Destination names
              default to the source name; rename any column that should land under a different name.
            </p>
          </div>
          <Button
            variant="ghost"
            size="icon"
            aria-label="Close column configuration"
            onClick={props.onClose}
          >
            <X className="h-4 w-4" />
          </Button>
        </div>

        <div className="flex-1 overflow-y-auto p-5">
          <div className="mb-3 flex flex-wrap items-center justify-between gap-2">
            <span className="text-sm font-medium">Columns</span>
            <div className="flex flex-wrap items-center gap-1">
              <Button size="sm" variant="outline" disabled={props.busy} onClick={() => setSelectedColumns(null)}>
                Select all
              </Button>
              <Button size="sm" variant="ghost" disabled={props.busy} onClick={resetColumnNames}>
                <RotateCcw className="h-3.5 w-3.5" />
                Reset names
              </Button>
            </div>
          </div>

          <div className="overflow-hidden rounded-lg border bg-card">
            <div className="grid grid-cols-[1.25rem_minmax(0,1fr)_1rem_minmax(0,1fr)] items-center gap-3 border-b bg-muted/40 px-3 py-2 text-[11px] font-semibold uppercase tracking-wider text-muted-foreground">
              <span />
              <span>Source column</span>
              <span />
              <span>Destination column</span>
            </div>
            {fields.length === 0 ? (
              <p className="px-4 py-6 text-center text-sm text-muted-foreground">
                This stream has no discovered columns yet.
              </p>
            ) : (
              <div className="divide-y">
                {fields.map((field) => {
                  const checked = selectedColumnsForSync.includes(field);
                  const required = requiredFields.includes(field);
                  const property = props.jsonSchema.properties?.[field];
                  const type = Array.isArray(property?.type) ? property.type.join(" | ") : property?.type;
                  const detail = [type, property?.format].filter(Boolean).join(" · ");
                  return (
                    <div
                      key={field}
                      className="grid grid-cols-[1.25rem_minmax(0,1fr)_1rem_minmax(0,1fr)] items-center gap-3 px-3 py-2"
                    >
                      <Checkbox
                        checked={checked}
                        disabled={props.busy || required}
                        className={required ? "disabled:opacity-100" : undefined}
                        title={required ? "Required by the cursor or primary key" : undefined}
                        aria-label={`Sync column ${field}`}
                        onCheckedChange={(value) => toggleColumn(field, value === true)}
                      />
                      <div className="min-w-0">
                        <div className="truncate font-mono text-sm">{field}</div>
                        <div className="truncate text-[11px] text-muted-foreground">
                          {detail || "any type"}
                          {required ? " · required" : ""}
                        </div>
                      </div>
                      <ArrowRight className="h-3.5 w-3.5 text-muted-foreground" />
                      <Input
                        value={columnNames[field] ?? field}
                        disabled={props.busy}
                        placeholder={field}
                        aria-label={`Destination name for ${field}`}
                        title={required ? "Keep this name stable while quality checks or transforms use it" : undefined}
                        className={`h-8 font-mono text-sm ${checked ? "" : "text-muted-foreground"}`}
                        onChange={(event) =>
                          setColumnNames((previous) => ({ ...previous, [field]: event.target.value }))
                        }
                      />
                    </div>
                  );
                })}
              </div>
            )}
          </div>

          <div className="mt-3 flex flex-wrap items-center justify-between gap-2 text-xs">
            <span className="text-muted-foreground">
              {selectedColumnsForSync.length} of {fields.length} columns will be synced
              {renamedCount > 0 ? `; ${renamedCount} renamed` : ""}.
            </span>
            {mappingErrors.length > 0 ? (
              <span className="text-destructive">{mappingErrors[0]}</span>
            ) : (
              <span className="text-muted-foreground">
                Names must start with a letter or underscore and use only letters, numbers, and underscores.
              </span>
            )}
          </div>

          <div className="mt-5 rounded-lg border p-4">
            <div className="mb-1 text-sm font-medium">Transformation (optional)</div>
            <p className="mb-3 text-xs leading-5 text-muted-foreground">
              POST mapped column values to an external API before writing to the destination. The
              response must be a JSON object (per row) or array (per batch) with the same keys and
              row count; returned values replace the mapped columns.
            </p>
            <div className="grid gap-3 sm:grid-cols-2">
              <label className="config-field sm:col-span-2">
                <span className="field-label">Transformation</span>
                <SelectField
                  value={transformId}
                  onValueChange={chooseTransform}
                  disabled={props.busy}
                  options={[
                    { value: "", label: "None" },
                    ...transformations
                      .filter((entry) => entry.enabled || entry.id === transformId)
                      .map((entry) => ({ value: entry.id, label: entry.name })),
                  ]}
                />
              </label>
              {selectedTransform && transformId ? (
                <>
                  <label className="config-field">
                    <span className="field-label">Mode</span>
                    <SelectField
                      value={transformMode}
                      onValueChange={(value) => setTransformMode(value as PayloadTransformMode)}
                      disabled={props.busy}
                      options={[
                        { value: "batch", label: "Per batch (recommended)" },
                        { value: "row_parallel", label: "Per row, parallel" },
                        { value: "row", label: "Per row, sequential" },
                      ]}
                    />
                  </label>
                  {transformMode === "batch" ? (
                    <div className="grid grid-cols-2 gap-2">
                      <label className="config-field">
                        <span className="field-label">Rows per call</span>
                        <Input
                          value={batchSize}
                          inputMode="numeric"
                          disabled={props.busy}
                          onChange={(event) => setBatchSize(event.target.value)}
                        />
                      </label>
                      <label className="config-field">
                        <span className="field-label">Max bytes per call</span>
                        <Input
                          value={maxBytes}
                          inputMode="numeric"
                          disabled={props.busy}
                          onChange={(event) => setMaxBytes(event.target.value)}
                        />
                      </label>
                    </div>
                  ) : null}
                  {transformMode === "row_parallel" ? (
                    <label className="config-field">
                      <span className="field-label">Rows in flight</span>
                      <Input
                        value={concurrency}
                        inputMode="numeric"
                        disabled={props.busy}
                        onChange={(event) => setConcurrency(event.target.value)}
                      />
                    </label>
                  ) : null}
                  <div className="sm:col-span-2">
                    <div className="mb-2 text-xs font-semibold uppercase tracking-wider text-muted-foreground">
                      Payload mapping
                    </div>
                    <div className="space-y-2">
                      {selectedTransform.attributes.map((attribute) => (
                        <div key={attribute} className="grid grid-cols-[minmax(0,1fr)_1rem_minmax(0,1fr)] items-center gap-2">
                          <span className="truncate font-mono text-sm">{attribute}</span>
                          <ArrowRight className="h-3.5 w-3.5 text-muted-foreground" />
                          <SelectField
                            value={attributeMapping[attribute] ?? ""}
                            onValueChange={(value) =>
                              setAttributeMapping((previous) => ({ ...previous, [attribute]: value }))
                            }
                            disabled={props.busy}
                            placeholder="Select column"
                            options={destinationColumns.map((column) => ({ value: column, label: column }))}
                          />
                        </div>
                      ))}
                    </div>
                  </div>
                </>
              ) : null}
            </div>
            {transformationError ? (
              <p className="mt-2 text-xs text-destructive">{transformationError}</p>
            ) : null}
          </div>
        </div>

        <div className="flex flex-wrap items-center justify-between gap-3 border-t bg-muted/20 px-5 py-3">
          <span className="text-xs text-muted-foreground">{props.footerNote}</span>
          <div className="flex items-center gap-2">
            <Button variant="outline" size="sm" disabled={props.busy} onClick={props.onClose}>
              Close
            </Button>
            <Button
              size="sm"
              disabled={
                props.busy || props.applyDisabled || mappingErrors.length > 0 || Boolean(transformationError)
              }
              onClick={apply}
            >
              {props.applyLabel}
            </Button>
          </div>
        </div>
      </div>
    </div>,
    document.body,
  );
}
