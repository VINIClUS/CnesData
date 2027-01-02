import { useEffect, useRef, useState } from "react";

import { MAIN_CONTENT_ID } from "./mainContent";

const _DESKTOP = "(min-width: 1024px)";
const _FOCUSABLE = "a[href], button:not([disabled]), select, input";

function wrapFocus(dialog: HTMLDialogElement, event: KeyboardEvent) {
  const items = [...dialog.querySelectorAll<HTMLElement>(_FOCUSABLE)];
  const edge = event.shiftKey ? items[0] : items.at(-1);
  if (document.activeElement !== edge) return;
  event.preventDefault();
  (event.shiftKey ? items.at(-1) : items[0])?.focus();
}

export function useModalDialog() {
  const ref = useRef<HTMLDialogElement>(null);
  const [open, setOpen] = useState(false);

  useEffect(() => {
    const dialog = ref.current;
    if (!open || !dialog) return;
    const desktop = window.matchMedia(_DESKTOP);
    const close = () => dialog.close();
    const onWiden = () => {
      close();
      document.getElementById(MAIN_CONTENT_ID)?.focus();
    };
    const onClose = () => setOpen(false);
    const onClick = (event: MouseEvent) => {
      if (event.target === dialog) close();
    };
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Tab") wrapFocus(dialog, event);
    };
    dialog.addEventListener("close", onClose);
    dialog.addEventListener("click", onClick);
    dialog.addEventListener("keydown", onKeyDown);
    desktop.addEventListener("change", onWiden);
    dialog.showModal();
    return () => {
      dialog.removeEventListener("close", onClose);
      dialog.removeEventListener("click", onClick);
      dialog.removeEventListener("keydown", onKeyDown);
      desktop.removeEventListener("change", onWiden);
      close();
    };
  }, [open]);

  return { ref, open, show: () => setOpen(true), close: () => ref.current?.close() };
}
