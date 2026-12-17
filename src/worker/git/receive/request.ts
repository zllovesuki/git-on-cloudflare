import type { ReceiveCommand } from "@/worker/git/operations/validation";
import { isValidOid } from "@/worker/common/hex";

export type ReceiveNegotiatedCapabilities = {
  reportStatus: boolean;
  sideBand64k: boolean;
  quiet: boolean;
  atomic: boolean;
  ofsDelta: boolean;
  agent?: string;
};

export type ParsedReceiveRequest = {
  commands: ReceiveCommand[];
  capabilities: ReceiveNegotiatedCapabilities;
};

function parseCapabilities(firstLine: string): ReceiveNegotiatedCapabilities {
  const nulIndex = firstLine.indexOf("\0");
  const capabilityText = nulIndex >= 0 ? firstLine.slice(nulIndex + 1).trim() : "";
  const tokens = capabilityText.length > 0 ? capabilityText.split(/\s+/) : [];

  let agent: string | undefined;
  for (const token of tokens) {
    if (token.startsWith("agent=")) {
      agent = token;
      break;
    }
  }

  return {
    reportStatus: tokens.includes("report-status"),
    sideBand64k: tokens.includes("side-band-64k"),
    quiet: tokens.includes("quiet"),
    atomic: tokens.includes("atomic"),
    ofsDelta: tokens.includes("ofs-delta"),
    agent,
  };
}

export function parseReceiveRequest(lines: string[]): ParsedReceiveRequest | undefined {
  if (lines.length === 0) return undefined;
  const commands: ReceiveCommand[] = [];
  const capabilities = parseCapabilities(lines[0] || "");

  for (let index = 0; index < lines.length; index++) {
    let line = lines[index] || "";
    if (index === 0) {
      const nulIndex = line.indexOf("\0");
      if (nulIndex >= 0) {
        line = line.slice(0, nulIndex);
      }
    }

    // Skipping a malformed command would apply only part of an atomic push.
    // Leave the full ref untouched for the ref-name validator.
    const oldOid = line.slice(0, 40);
    const newOid = line.slice(41, 81);
    if (line[40] !== " " || line[81] !== " " || !isValidOid(oldOid) || !isValidOid(newOid)) {
      return undefined;
    }
    commands.push({
      oldOid: oldOid.toLowerCase(),
      newOid: newOid.toLowerCase(),
      ref: line.slice(82),
    });
  }

  return { commands, capabilities };
}
