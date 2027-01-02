import { Link } from "@tanstack/react-router";
import { ArrowUpRight } from "lucide-react";

import type { Interesse } from "@/components/contact/contactInterest";
import { Button } from "@/components/ui/button";

type Props = { label: string; interesse: Interesse };

export function ContactLink({ label, interesse }: Props) {
  return (
    <Button className="w-fit" asChild>
      <Link to="/contato" search={{ interesse }}>
        <ArrowUpRight aria-hidden="true" />
        {label}
      </Link>
    </Button>
  );
}
