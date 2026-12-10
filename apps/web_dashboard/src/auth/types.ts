export type Me = {
  subject: string;
  issuer: string;
  email: string | null;
  display_name: string | null;
};

export function principalKey(user: Me | null): readonly string[] {
  if (!user) return ["anonymous"];
  return ["aws", user.issuer, user.subject];
}
