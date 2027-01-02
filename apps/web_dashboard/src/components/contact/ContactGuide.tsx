import { contact } from "@/i18n/contact";
import { marketing } from "@/i18n/marketing";

const _G = contact.guide;

export function ContactChannel() {
  return (
    <div className="space-y-4">
      <p className="text-sm text-nd-success">
        {_G.email}
        <a
          href={`mailto:${marketing.contactEmail}`}
          className="flex min-h-11 w-fit items-center hover:underline"
        >
          {marketing.contactEmail}
        </a>
      </p>
      <p className="text-xs text-nd-muted">{_G.sensitive}</p>
    </div>
  );
}

export function ContactGuide() {
  return (
    <aside className="hidden space-y-6 lg:block">
      <h2 className="whitespace-pre-line text-[1.75rem] font-semibold leading-[1.4] tracking-[-0.6px]">
        {_G.title}
      </h2>
      <p className="text-base text-nd-muted">{_G.description}</p>
      <dl>
        {_G.topics.map((topic) => (
          <div key={topic.title} className="space-y-1.5 border-b py-[18px]">
            <dt className="text-[0.9375rem] font-medium">{topic.title}</dt>
            <dd className="text-[0.8125rem] text-nd-muted">{topic.text}</dd>
          </div>
        ))}
      </dl>
      <ContactChannel />
    </aside>
  );
}
