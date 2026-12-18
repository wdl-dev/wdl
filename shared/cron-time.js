// Cron time helpers used by control for promote-time slot placement.
// Scheduler advancement lives in Rust croner and treats Redis cron hashes as
// the authority when repairing slot projections. JS stays on croner too so the
// two sides share one parser family, with parity fixtures pinning edge cases.
import { Cron } from "croner";
import schedulerTimezones from "./cron-timezones.js";

const FIELD_MAX = [59, 23, 31, 12, 7]; // minute, hour, day, month, weekday

/** @param {string} cron @param {string} timezone */
export function validateCronFields(cron, timezone) {
  // Intl also accepts numeric offsets and aliases such as PST that Jiff cannot resolve.
  // Compare like Jiff without changing the original timezone used in the cron ID.
  if (!schedulerTimezones.has(timezone.toLowerCase())) {
    throw new Error(`use a named IANA time zone supported by Scheduler instead of ${JSON.stringify(timezone)}`);
  }
  const parts = cron.trim().split(/\s+/u);
  if (parts.length !== 5) {
    throw new Error(`cron expression must have exactly 5 fields, got ${parts.length}`);
  }
  if (parts.some((part) => part.includes(":"))) {
    throw new Error("cron expression fields must not contain ':'");
  }
  // Rust Croner only recognizes '?' in the two day fields.
  if (parts[0].includes("?") || parts[1].includes("?") || parts[3].includes("?")) {
    throw new Error("use '*' instead of '?' in the minute, hour and month fields");
  }
  // Promote must also check range ends for retained triggers that skip parseCron().
  for (const [i, part] of parts.entries()) {
    if (!part.includes("/")) continue;
    for (const [, end] of part.matchAll(/-(\d+)\//g)) {
      if (Number(end) > FIELD_MAX[i]) {
        throw new Error(`cron field ${i + 1} range end ${end} exceeds ${FIELD_MAX[i]}`);
      }
    }
  }
  // Only a single weekday can omit '#' in Rust Croner's last-occurrence syntax.
  if (/[-/][a-z0-9]+L(?:,|$)/i.test(parts[4])) {
    throw new Error("use '#L' instead of 'L' after a weekday range or step");
  }
}

/** @param {string} cron @param {string} timezone */
export function parseCron(cron, timezone) {
  validateCronFields(cron, timezone);
  return new Cron(cron, { timezone, mode: "5-part" });
}

// Throws on invalid expression — upstream validator should have caught it.
/**
 * @param {string} cron
 * @param {string} timezone
 * @param {number} afterMs
 * @returns {number}
 */
export function nextFireMs(cron, timezone, afterMs) {
  const next = parseCron(cron, timezone).nextRun(new Date(afterMs));
  if (!next) throw new Error(`cron has no next fire time: ${cron}`);
  return next.getTime();
}

/**
 * @param {number} ms
 * @returns {number}
 */
export function slotMsFor(ms) {
  return Math.floor(ms / 60_000) * 60_000;
}
