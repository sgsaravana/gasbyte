import { useId, useMemo, useState } from "react";
import { ChevronDown } from "lucide-react";
import { cn } from "../lib/utils.ts";
import { Badge } from "./ui/badge.tsx";
import { Button } from "./ui/button.tsx";
import { Checkbox } from "./ui/checkbox.tsx";
import { Input } from "./ui/input.tsx";
import { Popover, PopoverContent, PopoverTrigger } from "./ui/popover.tsx";

export interface MultiSelectOption {
  value: string;
  label?: string;
  description?: string;
}

export function MultiSelect(props: {
  value: string[];
  options: Array<string | MultiSelectOption>;
  onChange: (value: string[]) => void;
  placeholder?: string;
  className?: string;
  disabled?: boolean;
}) {
  const id = useId();
  const [open, setOpen] = useState(false);
  const [query, setQuery] = useState("");
  const allOptions = useMemo<Array<{ value: string; label: string; description?: string }>>(() => {
    const normalized: Array<{ value: string; label: string; description?: string }> = props.options.map(
      (entry) =>
        typeof entry === "string"
          ? { value: entry, label: entry }
          : { ...entry, label: entry.label ?? entry.value },
    );
    const missing = props.value
      .filter((entry) => !normalized.some((option) => option.value === entry))
      .map((entry) => ({ value: entry, label: entry }));
    return [...normalized, ...missing];
  }, [props.options, props.value]);
  const visible = useMemo(() => {
    const needle = query.trim().toLowerCase();
    return needle
      ? allOptions.filter((option) =>
          [option.label, option.value, option.description ?? ""]
            .some((text) => text.toLowerCase().includes(needle)),
        )
      : allOptions;
  }, [allOptions, query]);
  const labelFor = (value: string): string =>
    allOptions.find((option) => option.value === value)?.label ?? value;
  const label =
    props.value.length === 0
      ? props.placeholder ?? "All"
      : props.value.length === 1
        ? labelFor(props.value[0]!)
        : `${props.value.length} selected`;

  const toggle = (entry: string) => {
    props.onChange(
      props.value.includes(entry)
        ? props.value.filter((selected) => selected !== entry)
        : [...props.value, entry],
    );
  };

  return (
    <div className="w-full">
      <Popover
        open={open}
        onOpenChange={(next) => {
          setOpen(next);
          if (!next) setQuery("");
        }}
      >
        <PopoverTrigger asChild>
          <button
            type="button"
            disabled={props.disabled}
            title={props.value.length > 0 ? props.value.join(", ") : undefined}
            className={cn(
              "flex h-9 w-full items-center justify-between gap-2 whitespace-nowrap rounded-md border border-input bg-transparent px-3 py-2 text-sm shadow-sm ring-offset-background focus:outline-none focus:ring-2 focus:ring-ring disabled:cursor-not-allowed disabled:opacity-50",
              props.className,
            )}
          >
            <span className={cn("truncate", props.value.length === 0 && "text-muted-foreground")}>
              {label}
            </span>
            <ChevronDown className="h-4 w-4 shrink-0 opacity-50" />
          </button>
        </PopoverTrigger>
        <PopoverContent className="w-[var(--radix-popover-trigger-width)] min-w-72 p-1">
          <div className="p-1">
            <Input
              value={query}
              onChange={(event) => setQuery(event.target.value)}
              onKeyDown={(event) => {
                if (event.key === "Enter") event.preventDefault();
              }}
              placeholder="Search…"
              className="h-8"
            />
          </div>
          <div className="max-h-64 overflow-auto">
            {visible.length === 0 ? (
              <p className="px-2 py-1.5 text-sm text-muted-foreground">No matches</p>
            ) : (
              visible.map((option, index) => {
                const entryId = `${id}-${index}`;
                return (
                  <label
                    key={option.value}
                    htmlFor={entryId}
                    className="flex cursor-pointer items-center gap-2 rounded-sm px-2 py-1.5 text-sm hover:bg-accent"
                  >
                    <Checkbox
                      id={entryId}
                      checked={props.value.includes(option.value)}
                      onCheckedChange={() => toggle(option.value)}
                    />
                    <span
                      className="min-w-0 flex-1 truncate"
                      title={option.description ? `${option.label} (${option.description})` : option.value}
                    >
                      {option.label}
                    </span>
                    {option.description ? (
                      <span
                        className="max-w-[45%] shrink-0 truncate text-xs text-muted-foreground"
                        title={option.description}
                      >
                        {option.description}
                      </span>
                    ) : null}
                  </label>
                );
              })
            )}
          </div>
          <div className="mt-1 flex items-center justify-between border-t p-1">
            <Button type="button" variant="ghost" size="sm" onClick={() => props.onChange([])}>
              Clear
            </Button>
            <Button type="button" variant="ghost" size="sm" onClick={() => setOpen(false)}>
              Done
            </Button>
          </div>
        </PopoverContent>
      </Popover>
      {props.value.length > 1 ? (
        <div className="mt-1.5 flex flex-wrap gap-1">
          {props.value.map((entry) => (
            <Badge
              key={entry}
              variant="muted"
              className="max-w-full font-normal"
              title={`${labelFor(entry)} (${entry})`}
            >
              <span className="truncate">{labelFor(entry)}</span>
            </Badge>
          ))}
        </div>
      ) : null}
    </div>
  );
}
