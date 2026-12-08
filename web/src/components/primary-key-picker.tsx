import { useId, useMemo, useState } from "react";
import { ChevronDown } from "lucide-react";
import { cn } from "../lib/utils.ts";
import { splitFields, togglePrimaryKeyField } from "../stream-validation.ts";
import { Button } from "./ui/button.tsx";
import { Checkbox } from "./ui/checkbox.tsx";
import { Popover, PopoverContent, PopoverTrigger } from "./ui/popover.tsx";

export function PrimaryKeyPicker(props: {
  value: string;
  fields: string[];
  onChange: (value: string) => void;
  className?: string;
  disabled?: boolean;
}) {
  const id = useId();
  const [open, setOpen] = useState(false);
  const selected = useMemo(() => splitFields(props.value), [props.value]);
  const options = useMemo(() => {
    const extra = selected.filter((field) => !props.fields.includes(field));
    return [...props.fields, ...extra];
  }, [props.fields, selected]);
  const label = selected.length > 0 ? selected.join(", ") : "Select primary key";

  return (
    <Popover open={open} onOpenChange={setOpen}>
      <PopoverTrigger asChild>
        <button
          type="button"
          disabled={props.disabled}
          title={selected.length > 0 ? label : undefined}
          aria-label="Primary key fields"
          className={cn(
            "flex h-9 w-full items-center justify-between gap-2 whitespace-nowrap rounded-md border border-input bg-transparent px-3 py-2 text-sm shadow-sm ring-offset-background placeholder:text-muted-foreground focus:outline-none focus:ring-2 focus:ring-ring disabled:cursor-not-allowed disabled:opacity-50",
            props.className,
          )}
        >
          <span className={cn("truncate", selected.length === 0 && "text-muted-foreground")}>{label}</span>
          <ChevronDown className="h-4 w-4 shrink-0 opacity-50" />
        </button>
      </PopoverTrigger>
      <PopoverContent className="w-64 p-1">
        <div className="max-h-64 overflow-auto">
          {options.length === 0 ? (
            <p className="px-2 py-1.5 text-sm text-muted-foreground">No fields</p>
          ) : (
            options.map((field, index) => {
              const fieldId = `${id}-${index}`;
              const checked = selected.includes(field);
              return (
                <label
                  key={field}
                  htmlFor={fieldId}
                  className="flex cursor-pointer items-center gap-2 rounded-sm px-2 py-1.5 text-sm hover:bg-accent"
                >
                  <Checkbox
                    id={fieldId}
                    checked={checked}
                    onCheckedChange={() => props.onChange(togglePrimaryKeyField(props.value, field))}
                  />
                  <span className="truncate">{field}</span>
                </label>
              );
            })
          )}
        </div>
        <div className="mt-1 flex items-center justify-between border-t p-1">
          <Button type="button" variant="ghost" size="sm" onClick={() => props.onChange("")}>
            Clear
          </Button>
          <Button type="button" variant="ghost" size="sm" onClick={() => setOpen(false)}>
            Done
          </Button>
        </div>
      </PopoverContent>
    </Popover>
  );
}
