"use client";

import { LineChart } from "echarts/charts";
import { GridComponent, TooltipComponent } from "echarts/components";
import * as echarts from "echarts/core";
import { SVGRenderer } from "echarts/renderers";
import { useEffect, useRef } from "react";
import type { Overview } from "@/lib/api";
import { clock, rate, short } from "@/lib/format";

echarts.use([LineChart, GridComponent, TooltipComponent, SVGRenderer]);

const WINDOW_MS = 5 * 60 * 1000;

export function ThroughputChart({ points }: { points: Overview["throughput"] }) {
  const box = useRef<HTMLDivElement>(null);
  const chart = useRef<echarts.ECharts | null>(null);

  useEffect(() => {
    const c = echarts.init(box.current!, null, { renderer: "svg" });
    chart.current = c;
    const paint = () => c.setOption(theme(box.current!));
    paint();
    const dark = matchMedia("(prefers-color-scheme: dark)");
    dark.addEventListener("change", paint);
    const resize = new ResizeObserver(() => c.resize());
    resize.observe(box.current!);
    return () => {
      dark.removeEventListener("change", paint);
      resize.disconnect();
      c.dispose();
    };
  }, []);

  useEffect(() => {
    const end = points.length ? Date.parse(points[points.length - 1]!.at) : Date.now();
    chart.current?.setOption({
      xAxis: { min: end - WINDOW_MS, max: end },
      series: [{ data: points.map((p) => [Date.parse(p.at), p.events_per_second]) }],
    });
  }, [points]);

  const known = points.filter((p) => p.events_per_second !== null);
  const peak = Math.max(0, ...known.map((p) => p.events_per_second!));
  return (
    <>
      <div ref={box} className="chart" role="img" aria-label={`Events per second over the last 5 minutes. Peak ${rate(peak)}.`} />
      <details className="table-view">
        <summary>Show as a table</summary>
        <div className="scroll">
          <table>
            <thead>
              <tr><th>Time</th><th className="num">Events per second</th></tr>
            </thead>
            <tbody>
              {points.toReversed().map((p) => (
                <tr key={p.at}>
                  <td className="mono">{clock(p.at)}</td>
                  <td className="num">{p.events_per_second === null ? "No reading" : rate(p.events_per_second)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </details>
    </>
  );
}

function theme(el: HTMLElement): echarts.EChartsCoreOption {
  const css = getComputedStyle(el);
  const v = (name: string) => css.getPropertyValue(name).trim();
  const text = { color: v("--ink-2"), fontFamily: css.fontFamily, fontSize: 12 };
  return {
    animation: false,
    grid: { left: 8, right: 14, top: 14, bottom: 4, outerBoundsMode: "same", outerBoundsContain: "axisLabel" },
    xAxis: {
      type: "time",
      splitNumber: 5,
      axisLine: { lineStyle: { color: v("--line-strong") } },
      axisTick: { show: false },
      axisLabel: { ...text, hideOverlap: true, formatter: (t: number) => clock(new Date(t).toISOString()).slice(0, 5) },
    },
    yAxis: {
      type: "value",
      min: 0,
      // Without a floor, an idle cluster would draw noise at full height.
      max: (r: { max: number }) => (r.max < 10 ? 10 : null),
      splitNumber: 4,
      splitLine: { lineStyle: { color: v("--line") } },
      axisLabel: { ...text, formatter: (n: number) => short(n) },
    },
    tooltip: {
      trigger: "axis",
      axisPointer: { type: "line", lineStyle: { color: v("--line-strong"), type: "solid" } },
      backgroundColor: v("--surface"),
      borderColor: v("--line-strong"),
      textStyle: { ...text, color: v("--ink") },
      formatter: (items: { value: [number, number | null] }[]) => {
        const p = items[0]?.value;
        if (!p) return "";
        const reading = p[1] === null || p[1] === undefined ? "No reading" : `<strong>${rate(p[1])}</strong> events/s`;
        return `${reading}<br>${clock(new Date(p[0]).toISOString())}`;
      },
    },
    series: [
      {
        type: "line",
        showSymbol: false,
        connectNulls: false,
        lineStyle: { width: 2, color: v("--series-1"), cap: "round", join: "round" },
        itemStyle: { color: v("--series-1") },
        areaStyle: { color: v("--series-1"), opacity: 0.1 },
      },
    ],
  };
}
