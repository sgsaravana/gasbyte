import { Select, SelectContent, SelectGroup, SelectItem, SelectLabel, SelectTrigger, SelectValue } from "./ui/select.tsx";
import { cn } from "../lib/utils.ts";

export interface SelectOption {
  value: string;
  label: string;
  disabled?: boolean;
  group?: string;
}

const EMPTY = "__empty__";

export function SelectField(props: {
  value: string;
  onValueChange: (value: string) => void;
  options: SelectOption[];
  placeholder?: string;
  className?: string;
  disabled?: boolean;
}) {
  const { value, onValueChange, options, placeholder, className, disabled } = props;
  const groups = new Map<string, SelectOption[]>();
  for (const option of options) {
    if (!option.group) continue;
    const list = groups.get(option.group) ?? [];
    list.push(option);
    groups.set(option.group, list);
  }
  const ungrouped = options.filter((option) => !option.group);
  return (
    <Select
      value={value === "" ? EMPTY : value}
      onValueChange={(next) => onValueChange(next === EMPTY ? "" : next)}
      disabled={disabled}
    >
      <SelectTrigger className={cn("w-full", className)}>
        <SelectValue placeholder={placeholder} />
      </SelectTrigger>
      <SelectContent>
        {placeholder ? <SelectItem value={EMPTY}>{placeholder}</SelectItem> : null}
        {ungrouped.map((option) => (
          <SelectItem key={option.value} value={option.value} disabled={option.disabled}>
            {option.label}
          </SelectItem>
        ))}
        {[...groups].map(([group, grouped]) => (
          <SelectGroup key={group}>
            <SelectLabel>{group}</SelectLabel>
            {grouped.map((option) => (
              <SelectItem key={option.value} value={option.value} disabled={option.disabled}>
                {option.label}
              </SelectItem>
            ))}
          </SelectGroup>
        ))}
      </SelectContent>
    </Select>
  );
}
