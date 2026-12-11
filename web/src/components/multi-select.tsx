import { useId, useMemo, useState } from "react";
import { ChevronDown } from "lucide-react";
import { cn } from "../lib/utils.ts";
import { Badge } from "./ui/badge.tsx";
import { Button } from "./ui/button.tsx";
import { Checkbox } from "./ui/checkbox.tsx";
import { Input } from "./ui/input.tsx";
import { Popover, PopoverContent, PopoverTrigger } from "./ui/popover.tsx";

export function MultiSelect(props: {
  value: string[];
  options: string[];
  onChange: (value: string[]) => void;
  placeholder?: string;
  className?: string;
  disabled?: boolean;
}) {
  const id = useId();
  const [open, setOpen] = useState(false);
  const [query, setQuery] = useState("");
  const allOptions = useMemo(() => {
    const missing = props.value.filter((entry) => !props.options.includes(entry));
    return [...props.options, ...missing];
  }, [props.options, props.value]);
  const visible = useMemo(() => {
    const needle = query.trim().toLowerCase();
    return needle
      ? allOptions.filter((entry) => entry.toLowerCase().includes(needle))
      : allOptions;
  }, [allOptions, query]);
  const label =
    props.value.length === 0
      ? props.placeholder ?? "All"
      : props.value.length === 1
        ? props.value[0]!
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
        <PopoverContent className="w-72 p-1">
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
              visible.map((entry, index) => {
                const entryId = `${id}-${index}`;
                return (
                  <label
                    key={entry}
                    htmlFor={entryId}
                    className="flex cursor-pointer items-center gap-2 rounded-sm px-2 py-1.5 text-sm hover:bg-accent"
                  >
                    <Checkbox
                      id={entryId}
                      checked={props.value.includes(entry)}
                      onCheckedChange={() => toggle(entry)}
                    />
                    <span className="truncate" title={entry}>
                      {entry}
                    </span>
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
            <Badge key={entry} variant="muted" className="max-w-full font-normal" title={entry}>
              <span className="truncate">{entry}</span>
            </Badge>
          ))}
        </div>
      ) : null}
    </div>
  );
}
