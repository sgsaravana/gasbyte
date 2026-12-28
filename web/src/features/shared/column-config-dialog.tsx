import { useEffect, useMemo, useState } from "react";
import { createPortal } from "react-dom";
import { ArrowRight, Columns3, Loader2, Play, RotateCcw, X } from "lucide-react";
import {
  api,
  type PayloadTransform,
  type PayloadTransformMode,
  type PayloadTransformShape,
  type StreamConfigRow,
  type StreamTransformationBinding,
  type TransformationPreviewResult,
  type TransformAttributeValue,
} from "../../api.ts";
import { SelectField } from "../../components/select-field.tsx";
import { Button } from "../../components/ui/button.tsx";
import { Checkbox } from "../../components/ui/checkbox.tsx";
import { Input } from "../../components/ui/input.tsx";
import { columnRenamesForSelection, validateColumnMapping } from "../../stream-validation.ts";
import type { ColumnSelection } from "./stream-selection.ts";
import { TransformationDiagnosticsPanel } from "./transformation-diagnostics.tsx";

interface AttributeValueDraft {
  source: "column" | "static";
  column: string;
  staticText: string;
}

function attributeDraftFromValue(
  attribute: string,
  value: TransformAttributeValue | undefined,
  destinationColumns: string[],
): AttributeValueDraft {
  if (value?.source === "static") {
    return { source: "static", column: "", staticText: JSON.stringify(value.value) };
  }
  if (value?.source === "column") {
    return { source: "column", column: value.column, staticText: "" };
  }
  return {
    source: "column",
    column: destinationColumns.includes(attribute) ? attribute : "",
    staticText: "",
  };
}

function parseAttributeValueDrafts(
  attributes: string[],
  payloadAttribute: string,
  drafts: Record<string, AttributeValueDraft>,
): Record<string, TransformAttributeValue> | null {
  const values: Record<string, TransformAttributeValue> = {};
  for (const attribute of attributes) {
    if (attribute === payloadAttribute) continue;
    const draft = drafts[attribute];
    if (!draft) return null;
    if (draft.source === "column") {
      if (!draft.column) return null;
      values[attribute] = { source: "column", column: draft.column };
      continue;
    }
    const text = draft.staticText.trim();
    if (!text) return null;
    try {
      const parsed: unknown = JSON.parse(text);
      if (parsed === undefined) return null;
      values[attribute] = { source: "static", value: parsed };
    } catch {
      return null;
    }
  }
  return values;
}

export function ColumnConfigDialog(props: {
  namespace: string;
  stream: string;
  jsonSchema: StreamConfigRow["schema"];
  selectedFields: string[] | null;
  columnRenames: Record<string, string>;
  transformation?: StreamTransformationBinding | null;
  preview?: {
    connectionId?: string;
    sourceId?: string;
    read: string;
    write: string;
    cursor: string | null;
    primaryKeys: string[];
    hashedFields: string[];
  };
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
  const [payloadShape, setPayloadShape] = useState<PayloadTransformShape>(
    props.transformation?.payloadShape ?? "mapped",
  );
  const [payloadAttribute, setPayloadAttribute] = useState(
    props.transformation?.payloadAttribute ?? "",
  );
  const [attributeValueDrafts, setAttributeValueDrafts] = useState<Record<string, AttributeValueDraft>>(
    () =>
      Object.fromEntries(
        Object.entries(props.transformation?.attributeValues ?? {}).map(([attribute, value]) => [
          attribute,
          attributeDraftFromValue(attribute, value, []),
        ]),
      ),
  );
  const [attributeMapping, setAttributeMapping] = useState<Record<string, string>>(
    props.transformation?.mapping ?? {},
  );
  const [batchSize, setBatchSize] = useState(String(props.transformation?.batchSize ?? 100));
  const [maxBytes, setMaxBytes] = useState(String(props.transformation?.maxBytes ?? 1_048_576));
  const [concurrency, setConcurrency] = useState(String(props.transformation?.concurrency ?? 4));
  const [previewBusy, setPreviewBusy] = useState(false);
  const [previewResult, setPreviewResult] = useState<TransformationPreviewResult | null>(null);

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
  useEffect(() => {
    if (!selectedTransform) return;
    const attributes = selectedTransform.attributes;
    setPayloadAttribute((current) => {
      if (current && attributes.includes(current)) return current;
      return attributes.length === 1 ? attributes[0]! : "";
    });
    setAttributeValueDrafts((previous) => {
      const next: Record<string, AttributeValueDraft> = {};
      let changed = false;
      let attributesChanged = false;
      for (const attribute of attributes) {
        const existing = previous[attribute];
        if (existing) {
          next[attribute] = existing;
        } else {
          next[attribute] = attributeDraftFromValue(attribute, undefined, destinationColumns);
          changed = true;
        }
      }
      if (Object.keys(previous).some((attribute) => !attributes.includes(attribute))) {
        attributesChanged = true;
      }
      if (!changed && !attributesChanged) return previous;
      return next;
    });
  }, [selectedTransform?.id]);
  const transformationError = useMemo(() => {
    if (transformLoadError) return transformLoadError;
    if (!transformId) return null;
    if (!selectedTransform) return "Loading transformation…";
    if (payloadShape === "mapped") {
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
    } else {
      const resolvedPayloadAttribute =
        payloadAttribute || (selectedTransform.attributes.length === 1 ? selectedTransform.attributes[0]! : "");
      if (!resolvedPayloadAttribute) {
        return "Select which input attribute should hold the payload row object";
      }
      if (!selectedTransform.attributes.includes(resolvedPayloadAttribute)) {
        return `Payload attribute "${resolvedPayloadAttribute}" is not declared on the transformation`;
      }
      for (const attribute of selectedTransform.attributes) {
        if (attribute === resolvedPayloadAttribute) continue;
        const draft = attributeValueDrafts[attribute];
        if (!draft) return `Configure a value for input attribute "${attribute}"`;
        if (draft.source === "column") {
          if (!draft.column) return `Choose a dynamic column for attribute "${attribute}"`;
          if (!destinationColumns.includes(draft.column)) {
            return `Column "${draft.column}" for "${attribute}" is not selected or was renamed`;
          }
        } else {
          const text = draft.staticText.trim();
          if (!text) return `Enter a JSON value for attribute "${attribute}"`;
          try {
            JSON.parse(text);
          } catch {
            return `Value for attribute "${attribute}" must be valid JSON (quote strings, e.g. "prod")`;
          }
        }
      }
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
    attributeValueDrafts,
    batchSize,
    concurrency,
    destinationColumns,
    maxBytes,
    payloadAttribute,
    payloadShape,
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
  const currentTransformation = (): StreamTransformationBinding | null => {
    if (!transformId || !selectedTransform) return null;
    const resolvedPayloadAttribute =
      payloadAttribute || (selectedTransform.attributes.length === 1 ? selectedTransform.attributes[0]! : "");
    const attributeValues =
      payloadShape === "row" && resolvedPayloadAttribute
        ? parseAttributeValueDrafts(
            selectedTransform.attributes,
            resolvedPayloadAttribute,
            attributeValueDrafts,
          )
        : {};
    return {
      transformId,
      mode: transformMode,
      payloadShape,
      payloadAttribute: payloadShape === "row" ? resolvedPayloadAttribute || null : null,
      attributeValues: attributeValues ?? {},
      mapping:
        payloadShape === "row"
          ? {}
          : Object.fromEntries(
              selectedTransform.attributes.map((attribute) => [attribute, attributeMapping[attribute]!]),
            ),
      batchSize: Number(batchSize) || 100,
      maxBytes: Number(maxBytes) || 1_048_576,
      concurrency: Number(concurrency) || 4,
    };
  };
  const apply = (): void => {
    if (props.applyDisabled || mappingErrors.length > 0 || transformationError) return;
    props.onApply({
      selectedFields: selectedColumnsForSync.length === fields.length ? null : selectedColumnsForSync,
      columnRenames,
      transformation: currentTransformation(),
    });
  };
  const runPreview = async (): Promise<void> => {
    const transformation = currentTransformation();
    const preview = props.preview;
    if (!transformation || !preview) return;
    const path = preview.connectionId
      ? `/connections/${encodeURIComponent(preview.connectionId)}/streams/${encodeURIComponent(props.namespace)}/${encodeURIComponent(props.stream)}/transformation/preview`
      : preview.sourceId
        ? `/sources/${encodeURIComponent(preview.sourceId)}/streams/${encodeURIComponent(props.namespace)}/${encodeURIComponent(props.stream)}/transformation/preview`
        : null;
    if (!path) return;
    setPreviewBusy(true);
    setPreviewResult(null);
    try {
      const result = await api<TransformationPreviewResult>(path, {
        method: "POST",
        body: JSON.stringify({
          read: preview.read,
          write: preview.write,
          cursor: preview.cursor,
          primaryKeys: preview.primaryKeys,
          selectedFields: selectedColumnsForSync.length === fields.length ? null : selectedColumnsForSync,
          columnRenames,
          hashedFields: preview.hashedFields,
          transformation,
        }),
      });
      setPreviewResult(result);
    } catch (caught) {
      setPreviewResult({
        ok: false,
        error: caught instanceof Error ? caught.message : String(caught),
      });
    } finally {
      setPreviewBusy(false);
    }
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
              POST data to an external API before writing to the destination. Use mapped attributes for
              a JSON object with the declared payload keys, or assign the entire row to one declared
              attribute and fill other attributes from dynamic columns or fixed values (arrays use one
              object per row in batch mode). Responses must mirror the request keys and row count.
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
                  <label className="config-field">
                    <span className="field-label">Payload format</span>
                    <SelectField
                      value={payloadShape}
                      onValueChange={(value) => setPayloadShape(value as PayloadTransformShape)}
                      disabled={props.busy}
                      options={[
                        { value: "mapped", label: "Mapped attributes (JSON object)" },
                        { value: "row", label: "Entire row (JSON object)" },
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
                  {payloadShape === "mapped" ? (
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
                  ) : (
                    <div className="space-y-3 sm:col-span-2">
                      <div className="rounded-md border bg-muted/30 p-3 text-xs leading-5 text-muted-foreground">
                        The whole destination row{" "}
                        <span className="font-mono text-foreground">
                          [{destinationColumns.join(", ") || "(no columns)"}]
                        </span>{" "}
                        is assigned to one declared input attribute. Other input attributes are sent
                        alongside it from a dynamic row column or a fixed manual JSON value. Responses
                        must mirror the same keys.
                      </div>
                      <label className="config-field">
                        <span className="field-label">Payload row attribute</span>
                        <SelectField
                          value={payloadAttribute}
                          onValueChange={setPayloadAttribute}
                          disabled={props.busy}
                          placeholder="Select input attribute"
                          options={selectedTransform.attributes.map((attribute) => ({
                            value: attribute,
                            label: attribute,
                          }))}
                        />
                      </label>
                      {selectedTransform.attributes.some(
                        (attribute) =>
                          attribute !==
                          (payloadAttribute ||
                            (selectedTransform.attributes.length === 1
                              ? selectedTransform.attributes[0]
                              : "")),
                      ) ? (
                        <div>
                          <div className="mb-2 text-xs font-semibold uppercase tracking-wider text-muted-foreground">
                            Other input attributes
                          </div>
                          <div className="space-y-2">
                            {selectedTransform.attributes
                              .filter(
                                (attribute) =>
                                  attribute !==
                                  (payloadAttribute ||
                                    (selectedTransform.attributes.length === 1
                                      ? selectedTransform.attributes[0]
                                      : "")),
                              )
                              .map((attribute) => {
                                const draft =
                                  attributeValueDrafts[attribute] ??
                                  attributeDraftFromValue(attribute, undefined, destinationColumns);
                                return (
                                  <div
                                    key={attribute}
                                    className="grid items-start gap-2 sm:grid-cols-[minmax(0,0.8fr)_minmax(0,0.9fr)_minmax(0,1.3fr)]"
                                  >
                                    <span className="truncate pt-2 font-mono text-sm">{attribute}</span>
                                    <SelectField
                                      value={draft.source}
                                      disabled={props.busy}
                                      onValueChange={(value) =>
                                        setAttributeValueDrafts((previous) => ({
                                          ...previous,
                                          [attribute]: {
                                            ...draft,
                                            source: value as AttributeValueDraft["source"],
                                          },
                                        }))
                                      }
                                      options={[
                                        { value: "column", label: "Dynamic from row column" },
                                        { value: "static", label: "Manual fixed value" },
                                      ]}
                                    />
                                    {draft.source === "column" ? (
                                      <SelectField
                                        value={draft.column}
                                        disabled={props.busy}
                                        placeholder="Select column"
                                        onValueChange={(value) =>
                                          setAttributeValueDrafts((previous) => ({
                                            ...previous,
                                            [attribute]: { ...draft, column: value },
                                          }))
                                        }
                                        options={destinationColumns.map((column) => ({
                                          value: column,
                                          label: column,
                                        }))}
                                      />
                                    ) : (
                                      <Input
                                        value={draft.staticText}
                                        disabled={props.busy}
                                        className="font-mono text-sm"
                                        placeholder={'"constant" or {"key":"value"}'}
                                        aria-label={`Fixed JSON value for ${attribute}`}
                                        onChange={(event) =>
                                          setAttributeValueDrafts((previous) => ({
                                            ...previous,
                                            [attribute]: {
                                              ...draft,
                                              staticText: event.target.value,
                                            },
                                          }))
                                        }
                                      />
                                    )}
                                  </div>
                                );
                              })}
                          </div>
                          <p className="mt-1 text-xs text-muted-foreground">
                            Dynamic sends the selected column value per record. Manual sends a fixed JSON
                            value (strings must be quoted, e.g. <code>"prod"</code>).
                          </p>
                        </div>
                      ) : null}
                    </div>
                  )}
                </>
              ) : null}
            </div>
            {transformationError ? (
              <p className="mt-2 text-xs text-destructive">{transformationError}</p>
            ) : null}
            {props.preview && selectedTransform && transformId ? (
              <div className="mt-3 border-t pt-3">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <p className="text-xs leading-5 text-muted-foreground">
                    Fetches a random record from the source, calls the transformation API once, and shows
                    the row that would be sent to the destination. Nothing is written.
                  </p>
                  <Button
                    type="button"
                    size="sm"
                    variant="outline"
                    disabled={props.busy || previewBusy || Boolean(transformationError)}
                    onClick={() => void runPreview()}
                  >
                    {previewBusy ? (
                      <Loader2 className="h-3.5 w-3.5 animate-spin" />
                    ) : (
                      <Play className="h-3.5 w-3.5" />
                    )}
                    {previewBusy ? "Testing…" : "Test with source record"}
                  </Button>
                </div>
                {previewResult ? (
                  previewResult.ok ? (
                    <div className="mt-3 space-y-3 rounded-md border bg-muted/30 p-3 text-xs">
                      <div className="flex flex-wrap items-center justify-between gap-2">
                        <span className="font-medium">Preview result</span>
                        {previewResult.skipped ? null : (
                          <span className="text-muted-foreground">
                            HTTP {previewResult.status_code} · {previewResult.duration_ms} ms
                          </span>
                        )}
                      </div>
                      {previewResult.skipped ? (
                        <p className="text-muted-foreground">
                          All mapped attributes are null for this sampled record, so the sync would skip the
                          transformation.
                        </p>
                      ) : null}
                      {previewResult.source_record ? (
                        <div>
                          <div className="mb-1 font-medium">Source record (random sample)</div>
                          <pre className="max-h-40 overflow-auto whitespace-pre-wrap rounded bg-background p-2 font-mono">
                            {JSON.stringify(previewResult.source_record, null, 2)}
                          </pre>
                        </div>
                      ) : null}
                      {previewResult.request_payload !== null && previewResult.request_payload !== undefined ? (
                        <div>
                          <div className="mb-1 font-medium">Request payload</div>
                          <pre className="max-h-40 overflow-auto whitespace-pre-wrap rounded bg-background p-2 font-mono">
                            {JSON.stringify(previewResult.request_payload, null, 2)}
                          </pre>
                        </div>
                      ) : null}
                      {previewResult.destination_record ? (
                        <div>
                          <div className="mb-1 font-medium">Transformed record sent to destination</div>
                          <pre className="max-h-48 overflow-auto whitespace-pre-wrap rounded bg-background p-2 font-mono">
                            {JSON.stringify(previewResult.destination_record, null, 2)}
                          </pre>
                        </div>
                      ) : null}
                      {previewResult.response !== null && previewResult.response !== undefined ? (
                        <details>
                          <summary className="cursor-pointer text-muted-foreground">API response</summary>
                          <pre className="mt-2 max-h-40 overflow-auto whitespace-pre-wrap rounded bg-background p-2 font-mono">
                            {JSON.stringify(previewResult.response, null, 2)}
                          </pre>
                        </details>
                      ) : null}
                    </div>
                  ) : (
                    <>
                      <p className="mt-2 text-xs text-destructive">
                        {previewResult.error ?? "Preview failed"}
                      </p>
                      {previewResult.diagnostics ? (
                        <TransformationDiagnosticsPanel diagnostics={previewResult.diagnostics} />
                      ) : null}
                    </>
                  )
                ) : null}
              </div>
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
