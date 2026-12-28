// These prices are proposals. Nothing is on sale. Change them here.
export const byocMonthly = 499; // US dollars for each data plane

export const rows: { feature: string; community: string; byoc: string; enterprise: string }[] = [
  { feature: "Topic, message and consumer group explorer", community: "Built", byoc: "Included", enterprise: "Included" },
  { feature: "Seeded event generator", community: "Built", byoc: "Included", enterprise: "Included" },
  { feature: "Assistant with your own model", community: "Built", byoc: "Included", enterprise: "Included" },
  { feature: "Flink pipelines", community: "Built", byoc: "Included", enterprise: "Included" },
  { feature: "Event replay", community: "Planned", byoc: "Included", enterprise: "Included" },
  { feature: "Traces, logs and incidents", community: "Planned", byoc: "Included", enterprise: "Included" },
  { feature: "Who runs the console", community: "You", byoc: "StreamOps", enterprise: "StreamOps or you" },
  { feature: "Where your events live", community: "Your machines", byoc: "Your cloud account", enterprise: "Your cloud account" },
  { feature: "Charge for data volume", community: "None", byoc: "None", enterprise: "None" },
  { feature: "Users", community: "One, no login", byoc: "Unlimited, with roles", enterprise: "Unlimited, single sign-on" },
  { feature: "Audit log export", community: "No", byoc: "No", enterprise: "Yes" },
  { feature: "Support", community: "GitHub issues", byoc: "Email", enterprise: "Agreed response times" },
];
