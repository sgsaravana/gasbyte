import { useEffect, useMemo, useState } from "react";
import { createPortal } from "react-dom";
import { ArrowRight, Columns3, Loader2, Play, RotateCcw, X } from "lucide-react";
import {
  api,
  type PayloadTransform,
  type PayloadTransformAttributeType,
  type PayloadTransformFormat,
  type PayloadTransformMode,
  type PayloadTransformResponseFormat,
  type StreamConfigRow,
  type StreamTransformationBinding,
  type TransformationPreviewResult,
  type TransformAttributeValue,
} from "../../api.ts";
import { SelectField } from "../../components/select-field.tsx";
import { Button } from "../../components/ui/button.tsx";
import { Checkbox } from "../../components/ui/checkbox.tsx";
import { Input } from "../../components/ui/input.tsx";
import {
  emptyManualDraft,
  isManualValueTypeCompatible,
  manualDraftFromValue,
  manualValuePlaceholder,
  manualValueTypeOptions,
  parseManualValue,
  type ManualValueType,
} from "../../manual-value.ts";
import { columnRenamesForSelection, validateColumnMapping } from "../../stream-validation.ts";
import type { ColumnSelection } from "./stream-selection.ts";
import { TransformationDiagnosticsPanel } from "./transformation-diagnostics.tsx";

interface AttributeValueDraft {
  source: "row" | "batch" | "column" | "static";
  column: string;
  manualType: ManualValueType;
  staticText: string;
}

function effectivePayloadFormat(format: PayloadTransformFormat): "object" | "array" {
  return format === "array" ? "array" : "object";
}

function attributeDraftFromValue(
  attribute: string,
  value: TransformAttributeValue | undefined,
  destinationColumns: string[],
  type: PayloadTransformAttributeType,
): AttributeValueDraft {
  const manual = emptyManualDraft(type);
  if (value?.source === "static") {
    const draft = manualDraftFromValue(type, value.value);
    return { source: "static", column: "", manualType: draft.manualType, staticText: draft.text };
  }
  const base = { column: "", manualType: manual.manualType, staticText: manual.text };
  if (value?.source === "row" || value?.source === "batch") {
    return { source: value.source, ...base };
  }
  if (value?.source === "column") {
    return { source: "column", ...base, column: value.column };
  }
  return {
    source: "column",
    ...base,
    column: destinationColumns.includes(attribute) ? attribute : "",
  };
}

function parseAttributeDrafts(
  attributes: string[],
  drafts: Record<string, AttributeValueDraft>,
  attributeTypes: Record<string, PayloadTransformAttributeType>,
): Record<string, TransformAttributeValue> | null {
  const values: Record<string, TransformAttributeValue> = {};
  for (const attribute of attributes) {
    const draft = drafts[attribute];
    if (!draft) return null;
    if (draft.source === "row") {
      values[attribute] = { source: "row" };
      continue;
    }
    if (draft.source === "batch") {
      values[attribute] = { source: "batch" };
      continue;
    }
    if (draft.source === "column") {
      if (!draft.column) return null;
      values[attribute] = { source: "column", column: draft.column };
      continue;
    }
    if (!isManualValueTypeCompatible(attributeTypes[attribute] ?? "any", draft.manualType)) {
      return null;
    }
    const parsed = parseManualValue(draft.manualType, draft.staticText);
    if ("error" in parsed) return null;
    values[attribute] = { source: "static", value: parsed.value };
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
  saveError?: string | null;
  onClose: () => void;
  onApply: (selection: ColumnSelection) => void;
}) {
  const fields = useMemo(() => Object.keys(props.jsonSchema.properties ?? {}), [props.jsonSchema]);
  const [step, setStep] = useState<"columns" | "transformation">("columns");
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
  const [bindingPayloadFormat, setBindingPayloadFormat] = useState<"" | "object" | "array">(
    props.transformation?.payloadFormat ?? "",
  );
  const [bindingResponseFormat, setBindingResponseFormat] =
    useState<PayloadTransformResponseFormat>(props.transformation?.responseFormat ?? "same");
  const [responseAttribute, setResponseAttribute] = useState(
    props.transformation?.responseAttribute ?? "",
  );
  const [attributeValueDrafts, setAttributeValueDrafts] = useState<Record<string, AttributeValueDraft>>({});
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
  const transformFormat = selectedTransform
    ? effectivePayloadFormat(selectedTransform.payload_format ?? "object")
    : "object";
  const effectiveFormat = bindingPayloadFormat || transformFormat;
  const batchMode = transformMode === "batch";
  useEffect(() => {
    if (!selectedTransform) return;
    const attributes = selectedTransform.attributes;
    const types = selectedTransform.attribute_types ?? {};
    setAttributeValueDrafts((previous) => {
      const next: Record<string, AttributeValueDraft> = {};
      let changed = false;
      for (const attribute of attributes) {
        const existing = previous[attribute];
        if (existing) {
          next[attribute] = existing;
        } else {
          const initial =
            props.transformation?.transformId === selectedTransform.id
              ? props.transformation.attributeValues?.[attribute]
              : undefined;
          next[attribute] = attributeDraftFromValue(
            attribute,
            initial,
            destinationColumns,
            types[attribute] ?? "any",
          );
          changed = true;
        }
      }
      if (Object.keys(previous).some((attribute) => !attributes.includes(attribute))) {
        changed = true;
      }
      if (!changed) return previous;
      return next;
    });
  }, [selectedTransform?.id]);
  useEffect(() => {
    setAttributeValueDrafts((previous) => {
      let changed = false;
      const next: Record<string, AttributeValueDraft> = {};
      for (const [attribute, draft] of Object.entries(previous)) {
        if (batchMode && draft.source === "row") {
          next[attribute] = { ...draft, source: "batch" };
          changed = true;
        } else if (!batchMode && draft.source === "batch") {
          next[attribute] = { ...draft, source: "row" };
          changed = true;
        } else {
          next[attribute] = draft;
        }
      }
      return changed ? next : previous;
    });
  }, [batchMode]);
  const transformationError = useMemo(() => {
    if (transformLoadError) return transformLoadError;
    if (!transformId) return null;
    if (!selectedTransform) return "Loading transformation…";
    const types = selectedTransform.attribute_types ?? {};
    for (const attribute of selectedTransform.attributes) {
      const draft = attributeValueDrafts[attribute];
      if (!draft) return `Configure a value for input attribute "${attribute}"`;
      const type = types[attribute] ?? "any";
      if (draft.source === "row") {
        if (batchMode) {
          return `Attribute "${attribute}" must receive the entire batch in per-batch mode`;
        }
        if (type !== "any" && type !== "object") {
          return `Attribute "${attribute}" receives the row payload and must be type object (declared ${type})`;
        }
        continue;
      }
      if (draft.source === "batch") {
        if (!batchMode) {
          return "The entire-batch source is only available in per-batch mode";
        }
        if (type !== "any" && type !== "array") {
          return `Attribute "${attribute}" receives the batch payload and must be type array (declared ${type})`;
        }
        continue;
      }
      if (draft.source === "column") {
        if (!draft.column) return `Choose a destination column for attribute "${attribute}"`;
        if (!destinationColumns.includes(draft.column)) {
          return `Column "${draft.column}" for "${attribute}" is not selected or was renamed`;
        }
        if (batchMode && type !== "any" && type !== "array") {
          return `Attribute "${attribute}" receives an array of column values in per-batch mode and must be type array (declared ${type})`;
        }
        continue;
      }
      if (!isManualValueTypeCompatible(type, draft.manualType)) {
        const allowed = manualValueTypeOptions(type)
          .map((option) => option.label)
          .join(", ");
        return `Manual value type for "${attribute}" must be ${allowed} to match declared type ${type}`;
      }
      const parsed = parseManualValue(draft.manualType, draft.staticText);
      if ("error" in parsed) {
        return `Value for attribute "${attribute}" ${parsed.error}`;
      }
    }
    if (responseAttribute) {
      if (!selectedTransform.attributes.includes(responseAttribute)) {
        return `Response attribute "${responseAttribute}" is not declared on this transformation`;
      }
      const responseDraft = attributeValueDrafts[responseAttribute];
      if (!responseDraft) return `Configure a value for response attribute "${responseAttribute}"`;
      if (
        responseDraft.source !== "row" &&
        responseDraft.source !== "batch" &&
        responseDraft.source !== "column"
      ) {
        return `Response attribute "${responseAttribute}" must use the row/batch payload or a destination column`;
      }
      if (batchMode && responseDraft.source !== "batch" && responseDraft.source !== "column") {
        return `Response attribute "${responseAttribute}" must use the entire batch or a destination column in per-batch mode`;
      }
      if (!batchMode && responseDraft.source !== "row" && responseDraft.source !== "column") {
        return `Response attribute "${responseAttribute}" must use the entire row or a destination column in per-row mode`;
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
    attributeValueDrafts,
    batchMode,
    batchSize,
    concurrency,
    destinationColumns,
    maxBytes,
    responseAttribute,
    selectedTransform,
    transformId,
    transformLoadError,
    transformMode,
  ]);
  const chooseTransform = (nextId: string): void => {
    setTransformId(nextId);
    const existing = props.transformation?.transformId === nextId ? props.transformation : null;
    setBindingPayloadFormat(existing?.payloadFormat ?? "");
    setBindingResponseFormat(existing?.responseFormat ?? "same");
    setResponseAttribute(existing?.responseAttribute ?? "");
    const definition = transformations.find((entry) => entry.id === nextId);
    if (!definition) {
      setAttributeValueDrafts({});
      return;
    }
    const types = definition.attribute_types ?? {};
    const next: Record<string, AttributeValueDraft> = {};
    for (const attribute of definition.attributes) {
      const initial =
        props.transformation?.transformId === nextId
          ? props.transformation.attributeValues?.[attribute]
          : undefined;
      next[attribute] = attributeDraftFromValue(
        attribute,
        initial,
        destinationColumns,
        types[attribute] ?? "any",
      );
    }
    setAttributeValueDrafts(next);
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
    const attributeValues =
      parseAttributeDrafts(
        selectedTransform.attributes,
        attributeValueDrafts,
        selectedTransform.attribute_types ?? {},
      ) ?? {};
    return {
      transformId,
      mode: transformMode,
      payloadFormat: bindingPayloadFormat || null,
      responseFormat: bindingResponseFormat,
      responseAttribute: responseAttribute || null,
      attributeValues,
      batchSize: Number(batchSize) || 100,
      maxBytes: Number(maxBytes) || 1_048_576,
      concurrency: Number(concurrency) || 4,
    };
  };
  const apply = (skipTransformation = false): void => {
    if (props.applyDisabled || mappingErrors.length > 0) return;
    if (!skipTransformation && transformationError) return;
    props.onApply({
      selectedFields: selectedColumnsForSync.length === fields.length ? null : selectedColumnsForSync,
      columnRenames,
      transformation: skipTransformation ? null : currentTransformation(),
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
            <div className="mt-2 flex flex-wrap items-center gap-2 text-[11px] text-muted-foreground">
              <span className={step === "columns" ? "font-semibold text-foreground" : undefined}>
                1. Columns
              </span>
              <span aria-hidden="true">→</span>
              <span className={step === "transformation" ? "font-semibold text-foreground" : undefined}>
                2. Transformation
              </span>
            </div>
            <p className="mt-1 text-xs leading-5 text-muted-foreground">
              {props.namespace}.{props.stream} ·{" "}
              {step === "columns"
                ? "choose the source columns to sync and rename destination columns if needed."
                : "optionally configure a transformation, or save the column settings without one."}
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
          {step === "columns" ? (
            <>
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
            </>
          ) : (
          <div className="rounded-lg border p-4">
            <div className="mb-1 text-sm font-medium">Transformation (optional)</div>
            <p className="mb-3 text-xs leading-5 text-muted-foreground">
              POST data to an external API before writing to the destination. Per-row modes bind the
              entire row; per-batch mode binds the entire batch. Every attribute can also use a dynamic
              destination column or a manual typed value, and you can choose an object or array request
              body independently of the mode. Responses must mirror the request structure.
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
                      .map((entry) => ({
                        value: entry.id,
                        label:
                          entry.kind === "inline_ts"
                            ? `${entry.name} (Inline TypeScript)`
                            : entry.name,
                      })),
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
                      value={bindingPayloadFormat}
                      onValueChange={(value) =>
                        setBindingPayloadFormat(value as "" | "object" | "array")
                      }
                      disabled={props.busy}
                      options={[
                        {
                          value: "",
                          label: `Use transformation format (${transformFormat})`,
                        },
                        { value: "object", label: "JSON object" },
                        { value: "array", label: "JSON array" },
                      ]}
                    />
                    <span className="field-hint">
                      Overrides the transformation default for this stream binding.
                    </span>
                  </label>
                  <label className="config-field">
                    <span className="field-label">Expected response format</span>
                    <SelectField
                      value={bindingResponseFormat}
                      onValueChange={(value) =>
                        setBindingResponseFormat(value as PayloadTransformResponseFormat)
                      }
                      disabled={props.busy}
                      options={[
                        { value: "same", label: "Same as request payload" },
                        { value: "object", label: "JSON object" },
                        { value: "array", label: "JSON array" },
                      ]}
                    />
                    <span className="field-hint">
                      What the API returns on success; values may be transformed.
                    </span>
                  </label>
                  <label className="config-field">
                    <span className="field-label">Response source</span>
                    <SelectField
                      value={responseAttribute}
                      onValueChange={setResponseAttribute}
                      disabled={props.busy}
                      options={[
                        { value: "", label: "Mirror request attributes" },
                        ...selectedTransform.attributes.map((attribute) => ({
                          value: attribute,
                          label: `Use response attribute "${attribute}"`,
                        })),
                      ]}
                    />
                    <span className="field-hint">
                      Mirror requires every request attribute in the response. Choose one attribute
                      to use its value as the transformed row or batch and ignore other response fields.
                    </span>
                  </label>
                  <div className="sm:col-span-2 rounded-md border bg-muted/30 p-3 text-xs leading-5 text-muted-foreground">
                    <div>
                      Effective payload format:{" "}
                      <span className="font-mono text-foreground">{effectiveFormat}</span>
                      {bindingPayloadFormat
                        ? " (stream override)"
                        : ` (transformation default)`}
                      {batchMode
                        ? " · The entire batch is sent under batch attributes."
                        : " · Each call sends one row under row attributes."}
                      {effectiveFormat === "array"
                        ? " · Each request body is a JSON array containing one attribute object."
                        : " · Each request body is one JSON attribute object."}
                    </div>
                    <div className="mt-1">
                      Response:{" "}
                      <span className="font-mono text-foreground">
                        {bindingResponseFormat === "same"
                          ? effectiveFormat
                          : bindingResponseFormat}
                      </span>
                      {" · "}
                      {responseAttribute
                        ? `selected attribute "${responseAttribute}" is synced to the destination`
                        : "all request attributes must mirror in the response"}
                    </div>
                    <div className="mt-1">
                      Destination columns:{" "}
                      <span className="font-mono text-foreground">
                        {destinationColumns.join(", ") || "(none)"}
                      </span>
                    </div>
                  </div>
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
                      Attribute bindings
                    </div>
                    <div className="space-y-2">
                      {selectedTransform.attributes.map((attribute) => {
                        const type = selectedTransform.attribute_types?.[attribute] ?? "any";
                        const draft =
                          attributeValueDrafts[attribute] ??
                          attributeDraftFromValue(attribute, undefined, destinationColumns, type);
                        const sourceOptions = batchMode
                          ? [
                              { value: "batch", label: "Entire batch" },
                              { value: "column", label: "Dynamic from row column" },
                              { value: "static", label: "Manual value" },
                            ]
                          : [
                              { value: "row", label: "Entire row" },
                              { value: "column", label: "Dynamic from row column" },
                              { value: "static", label: "Manual value" },
                            ];
                        return (
                          <div
                            key={attribute}
                            className="grid items-start gap-2 sm:grid-cols-[minmax(0,0.7fr)_minmax(0,0.9fr)_minmax(0,1.4fr)]"
                          >
                            <span className="truncate pt-2 font-mono text-sm">
                              {attribute}
                              <span className="ml-1 text-[11px] text-muted-foreground">({type})</span>
                            </span>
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
                              options={sourceOptions}
                            />
                            {draft.source === "row" ? (
                              <div className="pt-2 text-xs text-muted-foreground">
                                Full destination row object
                              </div>
                            ) : draft.source === "batch" ? (
                              <div className="pt-2 text-xs text-muted-foreground">
                                Entire batch array of row objects
                              </div>
                            ) : draft.source === "column" ? (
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
                              <div className="grid grid-cols-[minmax(0,0.85fr)_minmax(0,1.25fr)] gap-2">
                                <SelectField
                                  value={draft.manualType}
                                  disabled={props.busy}
                                  onValueChange={(value) =>
                                    setAttributeValueDrafts((previous) => ({
                                      ...previous,
                                      [attribute]: {
                                        ...draft,
                                        manualType: value as ManualValueType,
                                      },
                                    }))
                                  }
                                  options={manualValueTypeOptions(type)}
                                />
                                <Input
                                  value={draft.staticText}
                                  disabled={props.busy}
                                  className="font-mono text-sm"
                                  placeholder={manualValuePlaceholder(draft.manualType)}
                                  aria-label={`Manual value for ${attribute}`}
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
                              </div>
                            )}
                          </div>
                        );
                      })}
                    </div>
                    <p className="mt-1 text-xs text-muted-foreground">
                      Per-row modes offer the entire row, per-batch mode offers the entire batch, and
                      any attribute can use a selected destination column or a manual value. Manual
                      values choose an explicit type; strings use raw text and arrays/objects use JSON.
                    </p>
                  </div>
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
                    Fetches a random record from the source, runs the transformation once, and shows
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
                      <div>
                        <div className="font-medium">Preview result</div>
                        {previewResult.skipped ? null : (
                          <div className="mt-0.5 text-success">
                            {selectedTransform.kind === "inline_ts"
                              ? `Script completed · ${previewResult.duration_ms} ms`
                              : `HTTP ${previewResult.status_code} · ${previewResult.duration_ms} ms`}
                          </div>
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
                          <summary className="cursor-pointer text-muted-foreground">Transformation response</summary>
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
          )}
        </div>

        {props.saveError ? (
          <div className="border-t border-destructive/30 bg-destructive/10 px-5 py-2">
            <p className="text-xs text-destructive" role="alert">
              Save failed: {props.saveError}
            </p>
          </div>
        ) : null}

        <div className="flex flex-wrap items-center justify-between gap-3 border-t bg-muted/20 px-5 py-3">
          <span className="text-xs text-muted-foreground">{props.footerNote}</span>
          {step === "columns" ? (
            <div className="flex items-center gap-2">
              <Button variant="outline" size="sm" disabled={props.busy} onClick={props.onClose}>
                Close
              </Button>
              <Button
                size="sm"
                disabled={props.busy || props.applyDisabled || mappingErrors.length > 0}
                onClick={() => setStep("transformation")}
              >
                Next
                <ArrowRight className="h-3.5 w-3.5" />
              </Button>
            </div>
          ) : (
            <div className="flex flex-wrap items-center gap-2">
              <Button
                variant="outline"
                size="sm"
                disabled={props.busy}
                onClick={() => setStep("columns")}
              >
                Back
              </Button>
              <Button
                variant="outline"
                size="sm"
                disabled={props.busy || props.applyDisabled || mappingErrors.length > 0}
                onClick={() => apply(true)}
              >
                Save columns only
              </Button>
              <Button
                size="sm"
                disabled={
                  props.busy || props.applyDisabled || mappingErrors.length > 0 || Boolean(transformationError)
                }
                onClick={() => apply(false)}
              >
                {props.applyLabel}
              </Button>
            </div>
          )}
        </div>
      </div>
    </div>,
    document.body,
  );
}
