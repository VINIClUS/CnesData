import type { ReactNode } from "react";

import { AuthContext, type AuthContextValue } from "@/auth/AuthProvider";
import type { Me } from "@/auth/types";

const ISSUER = "https://cognito-idp.us-east-2.amazonaws.com/us-east-2_Example";
export const AWS_SCOPE = ["aws", ISSUER, "subject-1", 1] as const;
export const LOCAL_SCOPE = ["local", "u-1", 1] as const;

function sessionFor(user: Me, scope: readonly (string | number)[]): AuthContextValue {
  return {
    status: "authenticated",
    user,
    scope,
    accessToken: "tok",
    selectedTenantId: null,
    selectTenant: () => undefined,
    refresh: () => Promise.resolve(),
  };
}

const awsSession = sessionFor(
  { subject: "subject-1", issuer: ISSUER, email: "g@m", display_name: null },
  AWS_SCOPE,
);
const localSession = sessionFor(
  { user_id: "u-1", email: "g@m", tenant_id: "354130", role: "gestor" },
  LOCAL_SCOPE,
);

export function AwsSession({ children }: { children: ReactNode }) {
  return <AuthContext.Provider value={awsSession}>{children}</AuthContext.Provider>;
}

export function LocalSession({ children }: { children: ReactNode }) {
  return <AuthContext.Provider value={localSession}>{children}</AuthContext.Provider>;
}
