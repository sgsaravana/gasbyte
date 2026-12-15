import { Select, SelectContent, SelectGroup, SelectItem, SelectLabel, SelectTrigger, SelectValue } from "./ui/select.tsx";
import { cn } from "../lib/utils.ts";

export interface SelectOption {
  value: string;
  label: string;
  disabled?: boolean;
  group?: string;
}

const EMPTY_SENTINEL_BASE = "__select_empty__";

/**
 * Radix Select rejects empty string values, so map "" (and placeholder items)
 * onto a non-empty sentinel that cannot collide with any option or current value.
 */
export function SelectField(props: {
  value: string;
  onValueChange: (value: string) => void;
  options: SelectOption[];
  placeholder?: string;
  className?: string;
  disabled?: boolean;
}) {
  const { value, onValueChange, options, placeholder, className, disabled } = props;

  const reserved = new Set<string>();
  for (const option of options) {
    if (option.value !== "") reserved.add(option.value);
  }
  if (value !== "") reserved.add(value);

  let emptyValue = EMPTY_SENTINEL_BASE;
  while (reserved.has(emptyValue)) emptyValue = `${emptyValue}_`;

  const used = new Set<string>();
  const reverse = new Map<string, string>();
  const entries = options.map((option) => {
    let internal = option.value === "" ? emptyValue : option.value;
    if (used.has(internal)) {
      let suffix = 1;
      while (used.has(`${internal}__${suffix}`) || reserved.has(`${internal}__${suffix}`)) suffix += 1;
      internal = `${internal}__${suffix}`;
    }
    used.add(internal);
    reverse.set(internal, option.value);
    return { option, internal };
  });

  const groups = new Map<string, typeof entries>();
  const ungrouped: typeof entries = [];
  for (const entry of entries) {
    if (!entry.option.group) {
      ungrouped.push(entry);
      continue;
    }
    const list = groups.get(entry.option.group) ?? [];
    list.push(entry);
    groups.set(entry.option.group, list);
  }

  const hasEmptyOption = options.some((option) => option.value === "");

  return (
    <Select
      value={value === "" ? emptyValue : value}
      onValueChange={(next) => {
        const mapped = reverse.get(next);
        onValueChange(mapped !== undefined ? mapped : next === emptyValue ? "" : next);
      }}
      disabled={disabled}
    >
      <SelectTrigger className={cn("w-full", className)}>
        <SelectValue placeholder={placeholder} />
      </SelectTrigger>
      <SelectContent>
        {placeholder && !hasEmptyOption ? (
          <SelectItem value={emptyValue}>{placeholder}</SelectItem>
        ) : null}
        {ungrouped.map(({ option, internal }) => (
          <SelectItem key={internal} value={internal} disabled={option.disabled}>
            {option.label}
          </SelectItem>
        ))}
        {[...groups].map(([group, grouped]) => (
          <SelectGroup key={group}>
            <SelectLabel>{group}</SelectLabel>
            {grouped.map(({ option, internal }) => (
              <SelectItem key={internal} value={internal} disabled={option.disabled}>
                {option.label}
              </SelectItem>
            ))}
          </SelectGroup>
        ))}
      </SelectContent>
    </Select>
  );
}
