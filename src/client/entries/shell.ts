import { initThemeToggle } from "@/client/islands/theme-toggle";
import { onReady } from "../on-ready";

onReady(() => {
  initThemeToggle();

  // A local Wrangler preview or reverse proxy may rewrite the Worker host.
  // The address in the browser is the one the user can actually clone from.
  const command = document.querySelector<HTMLElement>("code[data-clone-path]");
  if (command?.dataset.clonePath) {
    command.textContent = `git clone ${location.origin}${command.dataset.clonePath}`;
  }
});
