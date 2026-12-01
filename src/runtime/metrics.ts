type Labels = Record<string, string>;
type MetricType = "counter" | "gauge";

interface Sample {
  labels: Labels;
  value: number;
}

interface Series {
  help: string;
  type: MetricType;
  samples: Map<string, Sample>;
}

function labelKey(labels: Labels): string {
  return Object.keys(labels)
    .sort()
    .map((key) => `${key}=${JSON.stringify(labels[key])}`)
    .join(",");
}

function renderLabels(labels: Labels): string {
  const entries = Object.keys(labels)
    .sort()
    .map((key) => `${key}="${String(labels[key]).replaceAll("\\", "\\\\").replaceAll('"', '\\"')}"`);
  return entries.length > 0 ? `{${entries.join(",")}}` : "";
}

export class MetricsRegistry {
  private readonly series = new Map<string, Series>();

  private get(name: string, help: string, type: MetricType): Series {
    let metric = this.series.get(name);
    if (!metric) {
      metric = { help, type, samples: new Map() };
      this.series.set(name, metric);
    }
    return metric;
  }

  counter(name: string, help: string): { inc: (labels?: Labels, value?: number) => void } {
    const metric = this.get(name, help, "counter");
    return {
      inc: (labels = {}, value = 1) => {
        const key = labelKey(labels);
        const sample = metric.samples.get(key) ?? { labels, value: 0 };
        sample.value += value;
        metric.samples.set(key, sample);
      },
    };
  }

  gauge(name: string, help: string): { set: (labels: Labels, value: number) => void } {
    const metric = this.get(name, help, "gauge");
    return {
      set: (labels, value) => {
        metric.samples.set(labelKey(labels), { labels, value });
      },
    };
  }

  render(): string {
    const lines: string[] = [];
    for (const [name, metric] of [...this.series.entries()].sort(([a], [b]) => a.localeCompare(b))) {
      lines.push(`# HELP ${name} ${metric.help}`);
      lines.push(`# TYPE ${name} ${metric.type}`);
      if (metric.samples.size === 0) {
        lines.push(`${name} 0`);
        continue;
      }
      for (const sample of metric.samples.values()) {
        lines.push(`${name}${renderLabels(sample.labels)} ${sample.value}`);
      }
    }
    return `${lines.join("\n")}\n`;
  }

  reset(): void {
    this.series.clear();
  }
}

export const metrics = new MetricsRegistry();
