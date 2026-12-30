import { useCallback, useEffect, useState } from "react";
import { History, Pencil, Plus, Trash2 } from "lucide-react";
import { api, type PayloadTransform, type SecretInfo } from "../../api.ts";
import { Button } from "../../components/ui/button.tsx";
import { Switch } from "../../components/ui/switch.tsx";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "../../components/ui/table.tsx";
import { TransformationEditor } from "./transformation-editor.tsx";
import TransformationHistoryDrawer from "./transformation-history-drawer.tsx";

export default function TransformationsView(props: {
  secrets: SecretInfo[];
  canEdit: boolean;
  onError: (message: string) => void;
}) {
  const [transformations, setTransformations] = useState<PayloadTransform[]>([]);
  const [editor, setEditor] = useState<{ transformation: PayloadTransform | null } | null>(null);
  const [historyFor, setHistoryFor] = useState<PayloadTransform | null>(null);
  const [busyId, setBusyId] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);

  const load = useCallback(async () => {
    try {
      const response = await api<{ transformations: PayloadTransform[] }>("/transformations");
      setTransformations(response.transformations);
      setLoading(false);
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
      setLoading(false);
    }
  }, [props.onError]);

  useEffect(() => {
    void load();
  }, [load]);

  const toggle = async (transformation: PayloadTransform, enabled: boolean) => {
    setBusyId(transformation.id);
    try {
      await api(`/transformations/${transformation.id}`, {
        method: "PATCH",
        body: JSON.stringify({ enabled }),
      });
      await load();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusyId(null);
    }
  };

  const remove = async (transformation: PayloadTransform) => {
    if (!window.confirm(`Delete transformation "${transformation.name}"?`)) return;
    setBusyId(transformation.id);
    try {
      await api(`/transformations/${transformation.id}`, { method: "DELETE" });
      await load();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusyId(null);
    }
  };

  return (
    <section>
      <div className="section-head">
        <div>
          <h2>Transformations</h2>
          <p className="mt-1 text-sm text-muted-foreground">
            External API calls or sandboxed inline TypeScript scripts that transform row payloads
            during sync. Bind one to a stream and configure each declared attribute.
          </p>
        </div>
        <Button disabled={!props.canEdit} onClick={() => setEditor({ transformation: null })}>
          <Plus className="h-4 w-4" />
          New transformation
        </Button>
      </div>

      <Table>
        <TableHeader>
          <TableRow>
            <TableHead>Name</TableHead>
            <TableHead>Endpoint</TableHead>
            <TableHead>Attributes</TableHead>
            <TableHead>Used by</TableHead>
            <TableHead>Enabled</TableHead>
            <TableHead />
          </TableRow>
        </TableHeader>
        <TableBody>
          {loading ? (
            <TableRow>
              <TableCell colSpan={6} className="text-muted-foreground">
                Loading transformations…
              </TableCell>
            </TableRow>
          ) : transformations.length === 0 ? (
            <TableRow>
              <TableCell colSpan={6} className="text-muted-foreground">
                No transformations yet. Create one, then bind it to a stream from the stream's column
                configuration.
              </TableCell>
            </TableRow>
          ) : (
            transformations.map((transformation) => (
              <TableRow key={transformation.id}>
                <TableCell>
                  <div className="font-medium">{transformation.name}</div>
                  {transformation.description ? (
                    <div className="text-xs text-muted-foreground">{transformation.description}</div>
                  ) : null}
                </TableCell>
                <TableCell className="max-w-[260px] truncate font-mono text-xs">
                  {transformation.kind === "inline_ts" ? (
                    <span>Inline TypeScript</span>
                  ) : (
                    transformation.url
                  )}
                </TableCell>
                <TableCell className="font-mono text-xs">
                  {transformation.attributes.join(", ")}
                </TableCell>
                <TableCell>{transformation.used_by ?? 0}</TableCell>
                <TableCell>
                  <Switch
                    checked={transformation.enabled}
                    disabled={!props.canEdit || busyId === transformation.id}
                    aria-label={`Enable ${transformation.name}`}
                    onCheckedChange={(value) => void toggle(transformation, value === true)}
                  />
                </TableCell>
                <TableCell className="whitespace-nowrap">
                  <div className="flex items-center gap-1">
                    <Button
                      variant="ghost"
                      size="icon"
                      aria-label={`Execution history for ${transformation.name}`}
                      onClick={() => setHistoryFor(transformation)}
                    >
                      <History className="h-4 w-4" />
                    </Button>
                    <Button
                      variant="ghost"
                      size="icon"
                      aria-label={`Edit ${transformation.name}`}
                      disabled={!props.canEdit || busyId === transformation.id}
                      onClick={() => setEditor({ transformation })}
                    >
                      <Pencil className="h-4 w-4" />
                    </Button>
                    <Button
                      variant="ghost"
                      size="icon"
                      aria-label={`Delete ${transformation.name}`}
                      disabled={!props.canEdit || busyId === transformation.id}
                      onClick={() => void remove(transformation)}
                    >
                      <Trash2 className="h-4 w-4" />
                    </Button>
                  </div>
                </TableCell>
              </TableRow>
            ))
          )}
        </TableBody>
      </Table>

      {editor ? (
        <TransformationEditor
          transformation={editor.transformation}
          secrets={props.secrets}
          onClose={() => setEditor(null)}
          onSaved={load}
          onError={props.onError}
        />
      ) : null}
      {historyFor ? (
        <TransformationHistoryDrawer
          transformation={historyFor}
          onClose={() => setHistoryFor(null)}
          onError={props.onError}
        />
      ) : null}
    </section>
  );
}
