import { Wrench } from "lucide-react";

import { Badge } from "@/components/ui/badge";
import { marketing } from "@/i18n/marketing";

export type Stage = keyof typeof marketing.stage;

export function StageBadge({
  stage = "desenvolvimento",
  className,
}: {
  stage?: Stage;
  className?: string;
}) {
  return (
    <Badge variant="success" dot={false} className={className}>
      <Wrench aria-hidden="true" className="size-3" />
      {marketing.stage[stage]}
    </Badge>
  );
}
