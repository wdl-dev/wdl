// node_modules/croner/dist/croner.js
function g(r3, e, t, n = 0, s = 0, a = 0, i = 0) {
  let o = r3 >= 0 && r3 < 100, u = Date.UTC(o ? r3 + 400 : r3, e, t, n, s, a, i);
  return o ? u - 126227808e5 : u;
}
function N(r3) {
  return g(r3.y, r3.m - 1, r3.d, r3.h, r3.i, r3.s);
}
function _(r3, e) {
  return r3.y === e.y && r3.m === e.m && r3.d === e.d && r3.h === e.h && r3.i === e.i && r3.s === e.s;
}
function $(r3) {
  let e = r3.substring(9);
  return /z/i.test(e) || e.includes("+") || e.includes("-");
}
function ee(r3, e) {
  let t = new Date(Date.parse(r3));
  if (isNaN(t)) throw new Error("Invalid ISO8601 passed to timezone parser.");
  if ($(r3)) return { tp: T(t.getUTCFullYear(), t.getUTCMonth() + 1, t.getUTCDate(), t.getUTCHours(), t.getUTCMinutes(), t.getUTCSeconds(), "Etc/UTC"), ms: t.getUTCMilliseconds() };
  let n = /^(\d{4}-\d{2}-\d{2})(?:[Tt ](\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?))?$/.exec(r3), s = n ? new Date(Date.parse(`${n[1]}T${n[2] ?? "00:00:00"}Z`)) : void 0;
  return s && !isNaN(s.getTime()) ? { tp: T(s.getUTCFullYear(), s.getUTCMonth() + 1, s.getUTCDate(), s.getUTCHours(), s.getUTCMinutes(), s.getUTCSeconds(), e), ms: s.getUTCMilliseconds() } : { tp: T(t.getFullYear(), t.getMonth() + 1, t.getDate(), t.getHours(), t.getMinutes(), t.getSeconds(), e), ms: t.getMilliseconds() };
}
function A(r3, e, t) {
  let { tp: n, ms: s } = ee(r3, e);
  return new Date(U(n, t).getTime() + s);
}
function U(r3, e) {
  let t = R(r3);
  if (t.kind === "single") return t.date;
  if (t.kind === "ambiguous") return t.earlier;
  if (e) throw new Error("Invalid date passed to fromTZ()");
  return t.after;
}
function R(r3) {
  let e = N(r3), t = (i) => W(new Date(i), r3.tz), n = e - t(e), s = p(new Date(n), r3.tz);
  if (_(s, r3)) {
    let i = N(s) - n, o = n - (t(n - Y) - i);
    if (o < n && _(p(new Date(o), r3.tz), r3)) return { kind: "ambiguous", earlier: new Date(o), later: new Date(n) };
    let u = n + (i - t(n + Y));
    return u > n && _(p(new Date(u), r3.tz), r3) ? { kind: "ambiguous", earlier: new Date(n), later: new Date(u) } : { kind: "single", date: new Date(n) };
  }
  let a = e - (N(s) - n);
  return _(p(new Date(a), r3.tz), r3) ? { kind: "single", date: new Date(a) } : { kind: "gap", before: new Date(Math.min(n, a)), after: new Date(Math.max(n, a)) };
}
var Y = 3 * 36e5;
function W(r3, e) {
  return N(p(r3, e)) - (r3.getTime() - r3.getUTCMilliseconds());
}
function x(r3, e, t) {
  let n = W(new Date(r3), t);
  for (; e - r3 > 1e3; ) {
    let s = r3 + Math.floor((e - r3) / 2e3) * 1e3;
    W(new Date(s), t) === n ? r3 = s : e = s;
  }
  return e;
}
function X(r3, e) {
  let t = R(p(new Date(r3), e));
  if (t.kind === "ambiguous") return r3 < t.later.getTime() ? "earlier" : "later";
}
var te = g(1, 0, 1);
var j = 864e5;
var H = /* @__PURE__ */ new Map();
function p(r3, e) {
  if (e === void 0) return T(r3.getFullYear(), r3.getMonth() + 1, r3.getDate(), r3.getHours(), r3.getMinutes(), r3.getSeconds());
  let t = H.get(e), n;
  try {
    t || (t = new Intl.DateTimeFormat("en-US", { timeZone: e, year: "numeric", month: "numeric", day: "numeric", hour: "numeric", minute: "numeric", second: "numeric", hour12: false }), H.set(e, t)), n = t.formatToParts(r3);
  } catch (i) {
    let o = i instanceof Error ? i.message : String(i);
    throw new RangeError(`toTZ: Invalid timezone '${e}' or date. Please provide a valid IANA timezone (e.g., 'America/New_York', 'Europe/Stockholm'). Original error: ${o}`);
  }
  let s = { year: 0, month: 0, day: 0, hour: 0, minute: 0, second: 0 };
  for (let i of n) (i.type === "year" || i.type === "month" || i.type === "day" || i.type === "hour" || i.type === "minute" || i.type === "second") && (s[i.type] = parseInt(i.value, 10));
  if (isNaN(s.year) || isNaN(s.month) || isNaN(s.day) || isNaN(s.hour) || isNaN(s.minute) || isNaN(s.second)) throw new Error(`toTZ: Failed to parse all date components from timezone '${e}'. This may indicate an invalid date or timezone configuration. Parsed components: ${JSON.stringify(s)}`);
  let a = r3.getTime() - te;
  return (a < -j || a < j && s.month === 12) && (s.year = 1 - s.year), s.hour === 24 && (s.hour = 0), { y: s.year, m: s.month, d: s.day, h: s.hour, i: s.minute, s: s.second, tz: e };
}
function T(r3, e, t, n, s, a, i) {
  return { y: r3, m: e, d: t, h: n, i: s, s: a, tz: i };
}
var O = [1, 2, 4, 8, 16];
var P = class r {
  pattern;
  timezone;
  mode;
  alternativeWeekdays;
  sloppyRanges;
  fixedTimeRule;
  second;
  minute;
  hour;
  day;
  month;
  dayOfWeek;
  year;
  lastDayOfMonth;
  lastWeekday;
  nearestWeekdays;
  starDOM;
  starDOW;
  starYear;
  useAndLogic;
  isFixedTime;
  constructor(e, t, n) {
    this.pattern = e, this.timezone = t, this.mode = n?.mode ?? "auto", this.alternativeWeekdays = n?.alternativeWeekdays ?? false, this.sloppyRanges = n?.sloppyRanges ?? false, this.fixedTimeRule = n?.fixedTimeRule ?? "single-value", this.second = Array(60).fill(0), this.minute = Array(60).fill(0), this.hour = Array(24).fill(0), this.day = Array(31).fill(0), this.month = Array(12).fill(0), this.dayOfWeek = Array(7).fill(0), this.year = [], this.lastDayOfMonth = false, this.lastWeekday = false, this.nearestWeekdays = Array(31).fill(0), this.starDOM = false, this.starDOW = false, this.starYear = false, this.useAndLogic = false, this.isFixedTime = false, this.parse();
  }
  parse() {
    if (!(typeof this.pattern == "string" || this.pattern instanceof String)) throw new TypeError("CronPattern: Pattern has to be of type string.");
    this.pattern.indexOf("@") >= 0 && (this.pattern = this.handleNicknames(this.pattern).trim());
    let e = this.pattern.match(/\S+/g) || [""], t = e.length;
    if (e.length < 5 || e.length > 7) throw new TypeError("CronPattern: invalid configuration format ('" + this.pattern + "'), exactly five, six, or seven space separated parts are required.");
    if (this.mode !== "auto") {
      let i;
      switch (this.mode) {
        case "5-part":
          i = 5;
          break;
        case "6-part":
          i = 6;
          break;
        case "7-part":
          i = 7;
          break;
        case "5-or-6-parts":
          i = [5, 6];
          break;
        case "6-or-7-parts":
          i = [6, 7];
          break;
        default:
          i = 0;
      }
      if (!(Array.isArray(i) ? i.includes(t) : t === i)) {
        let u = Array.isArray(i) ? i.join(" or ") : i.toString();
        throw new TypeError(`CronPattern: mode '${this.mode}' requires exactly ${u} parts, but pattern '${this.pattern}' has ${t} parts.`);
      }
    }
    if (e.length === 5 && e.unshift("0"), e.length === 6 && e.push("*"), this.pattern.indexOf("?") >= 0) for (let i = 0; i < e.length; i++) e[i] = e[i].replace(/\?/g, "*");
    if (this.starDOM = e[3].split(",")[0] === "*", e[3].toUpperCase().indexOf("L") >= 0) {
      let i = e[3].split(",");
      if (i.some((o) => o === "" || o.toUpperCase() !== "L" && o.toUpperCase() !== "LW" && /l/i.test(o))) throw new TypeError("CronPattern: Syntax error, L and LW have to be values of their own in day-of-month ('" + e[3] + "').");
      i.some((o) => o.toUpperCase() === "L") && (this.lastDayOfMonth = true), i.some((o) => o.toUpperCase() === "LW") && (this.lastWeekday = true), e[3] = i.filter((o) => !/^LW?$/i.test(o)).join(",");
    }
    if (e[6] == "*" && (this.starYear = true), e[4].length >= 3 && (e[4] = this.replaceAlpha(e[4], r.MONTH_NAMES)), e[5].length >= 3 && (e[5] = this.alternativeWeekdays ? this.replaceAlpha(e[5], r.DAY_NAMES_QUARTZ) : this.replaceAlpha(e[5], r.DAY_NAMES)), e[5].startsWith("+") && (this.useAndLogic = true, e[5] = e[5].substring(1), e[5] === "")) throw new TypeError("CronPattern: Day-of-week field cannot be empty after '+' modifier.");
    switch (this.starDOW = e[5].split(",")[0] === "*", this.mode) {
      case "5-part":
        e[0] = "0", e[6] = "*";
        break;
      case "6-part":
        e[6] = "*";
        break;
      case "5-or-6-parts":
        e[6] = "*";
        break;
      case "6-or-7-parts":
        break;
      case "7-part":
      case "auto":
        break;
    }
    this.throwAtIllegalCharacters(e), this.partToArray("second", e[0], 0, 1), this.partToArray("minute", e[1], 0, 1), this.partToArray("hour", e[2], 0, 1), this.partToArray("day", e[3], -1, 1), this.partToArray("month", e[4], -1, 1);
    let n = this.alternativeWeekdays ? -1 : 0;
    this.partToArray("dayOfWeek", e[5], n, 63), e[6] === "*" ? this.year = Array(1e4).fill(1) : (this.year = Array(1e4).fill(0), this.partToArray("year", e[6], 0, 1)), !this.alternativeWeekdays && this.dayOfWeek[7] && (this.dayOfWeek[0] = this.dayOfWeek[7]);
    let s = this.fixedTimeRule === "single-value", a = (i, o) => !i.includes("*") && !i.includes("/") && (!s || o.filter((u) => u).length === 1);
    this.isFixedTime = a(e[0], this.second) && a(e[1], this.minute) && a(e[2], this.hour);
  }
  partToArray(e, t, n, s) {
    let a = this[e];
    if (t === "" && !(e === "day" && (this.lastDayOfMonth || this.lastWeekday))) throw new TypeError("CronPattern: configuration entry " + e + " (" + t + ") is empty, check for trailing spaces.");
    if (t === "*") return a.fill(s);
    let i = t.split(",");
    if (i.length > 1) for (let o of i) this.partToArray(e, o, n, s);
    else t.includes("-") && t.includes("/") ? this.handleRangeWithStepping(t, e, n, s) : t.includes("-") ? this.handleRange(t, e, n, s) : t.includes("/") ? this.handleStepping(t, e, n, s) : t !== "" && this.handleNumber(t, e, n, s);
  }
  throwAtIllegalCharacters(e) {
    for (let t = 0; t < e.length; t++) if ((t === 3 ? /[^/*0-9,\-WwLl]+/ : t === 5 ? /[^/*0-9,\-#Ll]+/ : /[^/*0-9,\-]+/).test(e[t])) throw new TypeError("CronPattern: configuration entry " + t + " (" + e[t] + ") contains illegal characters.");
  }
  handleNumber(e, t, n, s) {
    let a = this.extractNth(e, t), i = e.toUpperCase().includes("W");
    if (t !== "day" && i) throw new TypeError("CronPattern: Nearest weekday modifier (W) only allowed in day-of-month.");
    i && (t = "nearestWeekdays");
    let o = i ? a[0].replace(/W$/i, "") : a[0], u = r.toNumber(o) + n;
    if (isNaN(u)) throw new TypeError("CronPattern: " + t + " is not a number: '" + e + "'");
    this.setPart(t, u, a[1] || s);
  }
  setPart(e, t, n) {
    if (!Object.prototype.hasOwnProperty.call(this, e)) throw new TypeError("CronPattern: Invalid part specified: " + e);
    if (e === "dayOfWeek") {
      if (t === 7 && !this.alternativeWeekdays && (t = 0), t < 0 || t > 6) throw new RangeError("CronPattern: Invalid value for dayOfWeek: " + t);
      this.setNthWeekdayOfMonth(t, n);
      return;
    }
    if (e === "second" || e === "minute") {
      if (t < 0 || t >= 60) throw new RangeError("CronPattern: Invalid value for " + e + ": " + t);
    } else if (e === "hour") {
      if (t < 0 || t >= 24) throw new RangeError("CronPattern: Invalid value for " + e + ": " + t);
    } else if (e === "day" || e === "nearestWeekdays") {
      if (t < 0 || t >= 31) throw new RangeError("CronPattern: Invalid value for " + e + ": " + t);
    } else if (e === "month") {
      if (t < 0 || t >= 12) throw new RangeError("CronPattern: Invalid value for " + e + ": " + t);
    } else if (e === "year" && (t < 1 || t >= 1e4)) throw new RangeError("CronPattern: Invalid value for " + e + ": " + t + " (supported range: 1-9999)");
    this[e][t] = n;
  }
  static toNumber(e) {
    return /^\d+$/.test(e) ? parseInt(e, 10) : NaN;
  }
  validateNotNaN(e, t) {
    if (isNaN(e)) throw new TypeError(t);
  }
  validateRange(e, t, n, s, a) {
    if (e > t) throw new TypeError("CronPattern: From value is larger than to value: '" + a + "'");
    if (n !== void 0) {
      if (n === 0) throw new TypeError("CronPattern: Syntax error, illegal stepping: 0");
      if (n > this[s].length) throw new TypeError("CronPattern: Syntax error, steps cannot be greater than maximum value of part (" + this[s].length + ")");
    }
  }
  rangeEnd(e, t, n) {
    return n === "dayOfWeek" && this.alternativeWeekdays && e > t && e >= 0 && e <= 6 && t >= 0 && t <= 6 ? t + 7 : t;
  }
  handleRangeWithStepping(e, t, n, s) {
    if (e.toUpperCase().includes("W")) throw new TypeError("CronPattern: Syntax error, W is not allowed in ranges with stepping.");
    let a = this.extractNth(e, t), i = a[0].match(/^(\d+)-(\d+)\/(\d+)$/);
    if (i === null) throw new TypeError("CronPattern: Syntax error, illegal range with stepping: '" + e + "'");
    let [, o, u, h] = i, l = parseInt(o, 10) + n, m = parseInt(u, 10) + n, f = parseInt(h, 10);
    this.validateNotNaN(l, "CronPattern: Syntax error, illegal lower range (NaN)"), this.validateNotNaN(m, "CronPattern: Syntax error, illegal upper range (NaN)"), this.validateNotNaN(f, "CronPattern: Syntax error, illegal stepping: (NaN)");
    let y = this.rangeEnd(l, m, t);
    this.validateRange(l, y, f, t, e);
    for (let v = l; v <= y; v += f) this.setPart(t, y > m ? v % 7 : v, a[1] || s);
  }
  extractNth(e, t) {
    let n = e, s;
    if (n.includes("#")) {
      if (t !== "dayOfWeek") throw new Error("CronPattern: nth (#) only allowed in day-of-week field");
      let a = n.split("#");
      if (a.length !== 2 || a[1] === "") throw new TypeError("CronPattern: Syntax error, illegal nth weekday: '" + e + "'");
      n = a[0], s = a[1];
    } else if (n.toUpperCase().endsWith("L")) {
      if (t !== "dayOfWeek") throw new Error("CronPattern: L modifier only allowed in day-of-week field (use L alone for day-of-month)");
      s = "L", n = n.slice(0, -1);
    }
    return [n, s];
  }
  handleRange(e, t, n, s) {
    if (e.toUpperCase().includes("W")) throw new TypeError("CronPattern: Syntax error, W is not allowed in a range.");
    let a = this.extractNth(e, t), i = a[0].split("-");
    if (i.length !== 2) throw new TypeError("CronPattern: Syntax error, illegal range: '" + e + "'");
    let o = r.toNumber(i[0]) + n, u = r.toNumber(i[1]) + n;
    this.validateNotNaN(o, "CronPattern: Syntax error, illegal lower range (NaN)"), this.validateNotNaN(u, "CronPattern: Syntax error, illegal upper range (NaN)");
    let h = this.rangeEnd(o, u, t);
    this.validateRange(o, h, void 0, t, e);
    for (let l = o; l <= h; l++) this.setPart(t, h > u ? l % 7 : l, a[1] || s);
  }
  handleStepping(e, t, n, s) {
    if (e.toUpperCase().includes("W")) throw new TypeError("CronPattern: Syntax error, W is not allowed in parts with stepping.");
    let a = this.extractNth(e, t), i = a[0].split("/");
    if (i.length !== 2) throw new TypeError("CronPattern: Syntax error, illegal stepping: '" + e + "'");
    if (this.sloppyRanges) i[0] === "" && (i[0] = "*");
    else {
      if (i[0] === "") throw new TypeError("CronPattern: Syntax error, stepping with missing prefix ('" + e + "') is not allowed. Use wildcard (*/step) or range (min-max/step) instead.");
      if (i[0] !== "*") throw new TypeError("CronPattern: Syntax error, stepping with numeric prefix ('" + e + "') is not allowed. Use wildcard (*/step) or range (min-max/step) instead.");
    }
    let o = 0;
    i[0] !== "*" && (o = r.toNumber(i[0]) + n, this.validateNotNaN(o, "CronPattern: Syntax error, illegal stepping start (NaN)"));
    let u = r.toNumber(i[1]);
    this.validateNotNaN(u, "CronPattern: Syntax error, illegal stepping: (NaN)"), this.validateRange(0, this[t].length - 1, u, t, e);
    for (let h = o; h < this[t].length; h += u) t === "year" && h === 0 || this.setPart(t, h, a[1] || s);
  }
  replaceAlpha(e, t) {
    let n = e;
    for (let [s, a] of Object.entries(t)) n = n.replace(new RegExp(s, "gi"), (i, o, u) => {
      let h = o + i.length - 3, l = u.charAt(h - 1), m = u.charAt(h + 3);
      if (/[a-z\d/#]/i.test(l) || /[a-km-z\d]/i.test(m)) throw new TypeError(`CronPattern: Syntax error, a month or day name has to stand alone ('${e}').`);
      return i.charAt(0) === "-" && /(^|[^a-z\d])sun$/i.test(u.slice(0, o)) ? "-0" : a;
    });
    return n;
  }
  static DAY_NAMES = { "-sun": "-7", sun: "0", mon: "1", tue: "2", wed: "3", thu: "4", fri: "5", sat: "6" };
  static DAY_NAMES_QUARTZ = { sun: "1", mon: "2", tue: "3", wed: "4", thu: "5", fri: "6", sat: "7" };
  static MONTH_NAMES = { jan: "1", feb: "2", mar: "3", apr: "4", may: "5", jun: "6", jul: "7", aug: "8", sep: "9", oct: "10", nov: "11", dec: "12" };
  static NICKNAME_MAP = { "@yearly": "0 0 1 1 *", "@annually": "0 0 1 1 *", "@monthly": "0 0 1 * *", "@weekly": "0 0 * * SUN", "@daily": "0 0 * * *", "@midnight": "0 0 * * *", "@hourly": "0 * * * *" };
  handleNicknames(e) {
    let t = e.trim().toLowerCase();
    if (t === "@reboot") throw new TypeError("CronPattern: @reboot is not supported in this environment. This is an event-based trigger that requires system startup detection.");
    return r.NICKNAME_MAP[t] || e;
  }
  setNthWeekdayOfMonth(e, t) {
    if (typeof t != "number" && t.toUpperCase() === "L") this.dayOfWeek[e] = this.dayOfWeek[e] | 32;
    else if (t === 63) this.dayOfWeek[e] = 63;
    else if (t < 6 && t > 0) this.dayOfWeek[e] = this.dayOfWeek[e] | O[t - 1];
    else throw new TypeError(`CronPattern: nth weekday out of range, should be 1-5 or L. Value: ${t}, Type: ${typeof t}`);
  }
};
var re = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
var c = [["month", "year", 0], ["day", "month", -1], ["hour", "day", 0], ["minute", "hour", 0], ["second", "minute", 0]];
var d = class r2 {
  tz;
  instantMs;
  instantFields;
  ms;
  second;
  minute;
  hour;
  day;
  month;
  year;
  constructor(e, t) {
    if (this.tz = t, e && e instanceof Date) if (!isNaN(e)) this.fromDate(e);
    else throw new TypeError("CronDate: Invalid date passed to CronDate constructor");
    else if (e == null) this.fromDate(/* @__PURE__ */ new Date());
    else if (e && typeof e == "string") this.fromString(e);
    else if (e instanceof r2) this.fromCronDate(e);
    else throw new TypeError("CronDate: Invalid type (" + typeof e + ") passed to CronDate constructor");
  }
  getLastDayOfMonth(e, t) {
    return t !== 1 ? re[t] : new Date(g(e, t + 1, 0)).getUTCDate();
  }
  getLastWeekday(e, t) {
    let n = this.getLastDayOfMonth(e, t), a = new Date(g(e, t, n)).getUTCDay();
    return a === 0 ? n - 2 : a === 6 ? n - 1 : n;
  }
  getNearestWeekday(e, t, n) {
    let s = this.getLastDayOfMonth(e, t);
    if (n > s) return -1;
    let i = new Date(g(e, t, n)).getUTCDay();
    return i === 0 ? n === s ? n - 2 : n + 1 : i === 6 ? n === 1 ? n + 2 : n - 1 : n;
  }
  isNthWeekdayOfMonth(e, t, n, s) {
    let i = new Date(g(e, t, n)).getUTCDay(), o = 0;
    for (let u = 1; u <= n; u++) new Date(g(e, t, u)).getUTCDay() === i && o++;
    if (s & 63 && O[o - 1] & s) return true;
    if (s & 32) {
      let u = this.getLastDayOfMonth(e, t);
      for (let h = n + 1; h <= u; h++) if (new Date(g(e, t, h)).getUTCDay() === i) return false;
      return true;
    }
    return false;
  }
  fromDate(e) {
    if (this.tz !== void 0) if (typeof this.tz == "number") this.ms = e.getUTCMilliseconds(), this.second = e.getUTCSeconds(), this.minute = e.getUTCMinutes() + this.tz, this.hour = e.getUTCHours(), this.day = e.getUTCDate(), this.month = e.getUTCMonth(), this.year = e.getUTCFullYear(), this.apply();
    else try {
      let t = p(e, this.tz);
      this.ms = e.getMilliseconds(), this.second = t.s, this.minute = t.i, this.hour = t.h, this.day = t.d, this.month = t.m - 1, this.year = t.y, this.cacheInstant(e.getTime() - this.ms);
    } catch (t) {
      let n = t instanceof Error ? t.message : String(t);
      throw new TypeError(`CronDate: Failed to convert date to timezone '${this.tz}'. This may happen with invalid timezone names or dates. Original error: ${n}`);
    }
    else this.ms = e.getMilliseconds(), this.second = e.getSeconds(), this.minute = e.getMinutes(), this.hour = e.getHours(), this.day = e.getDate(), this.month = e.getMonth(), this.year = e.getFullYear(), this.cacheInstant(e.getTime() - this.ms);
  }
  cacheInstant(e) {
    this.instantMs = e;
    let { year: t, month: n, day: s, hour: a, minute: i, second: o } = this;
    this.instantFields = [t, n, s, a, i, o, this.tz];
  }
  cachedInstant() {
    let e = this.instantFields;
    if (!(e === void 0 || e[6] !== this.tz) && !(e[5] !== this.second || e[4] !== this.minute || e[3] !== this.hour) && !(e[2] !== this.day || e[1] !== this.month || e[0] !== this.year)) return this.instantMs;
  }
  fromCronDate(e) {
    this.tz = e.tz, this.year = e.year, this.month = e.month, this.day = e.day, this.hour = e.hour, this.minute = e.minute, this.second = e.second, this.ms = e.ms, this.instantMs = e.instantMs, this.instantFields = e.instantFields;
  }
  apply() {
    if (this.month > 11 || this.month < 0 || this.day > this.getLastDayOfMonth(this.year, this.month) || this.day < 1 || this.hour > 23 || this.minute > 59 || this.second > 59 || this.hour < 0 || this.minute < 0 || this.second < 0) {
      let e = /* @__PURE__ */ new Date(0);
      return e.setUTCFullYear(this.year, this.month, this.day), e.setUTCHours(this.hour, this.minute, this.second, this.ms), this.ms = e.getUTCMilliseconds(), this.second = e.getUTCSeconds(), this.minute = e.getUTCMinutes(), this.hour = e.getUTCHours(), this.day = e.getUTCDate(), this.month = e.getUTCMonth(), this.year = e.getUTCFullYear(), true;
    } else return false;
  }
  fromString(e) {
    if (typeof this.tz == "number") {
      if ($(e)) return this.fromDate(A(e));
      let t = A(e, "Etc/UTC");
      this.ms = t.getUTCMilliseconds(), this.second = t.getUTCSeconds(), this.minute = t.getUTCMinutes(), this.hour = t.getUTCHours(), this.day = t.getUTCDate(), this.month = t.getUTCMonth(), this.year = t.getUTCFullYear(), this.apply();
    } else return this.fromDate(A(e, this.tz));
  }
  findNext(e, t, n, s) {
    return this._findMatch(e, t, n, s, 1);
  }
  _matchDayValue(e, t, n, s) {
    let a = e;
    if (!a) {
      for (let i = 0; i < n.nearestWeekdays.length; i++) if (n.nearestWeekdays[i]) {
        let o = this.getNearestWeekday(this.year, this.month, i + 1);
        if (o !== -1 && o === t) {
          a = 1;
          break;
        }
      }
    }
    if (n.lastWeekday) {
      let i = this.getLastWeekday(this.year, this.month);
      t === i && (a = 1);
    }
    if (n.lastDayOfMonth) {
      let i = this.getLastDayOfMonth(this.year, this.month);
      t === i && (a = 1);
    }
    if (!n.starDOW) {
      let i = new Date(g(this.year, this.month, 1, 0, 0, 0, 0)).getUTCDay(), o = n.dayOfWeek[(i + (t - 1)) % 7];
      o && o & 63 && (o = this.isNthWeekdayOfMonth(this.year, this.month, t, o) ? 1 : 0), n.useAndLogic ? a = a && o : !s.domAndDow && !n.starDOM ? a = a || o : a = a && o;
    }
    return a;
  }
  _findMatch(e, t, n, s, a) {
    let i = this[t], o = t === "day" ? this.getLastDayOfMonth(this.year, this.month) : 0, u = this[t] + s, h = a === 1 ? (l) => l < n[t].length : (l) => l >= 0;
    for (let l = u; h(l); l += a) {
      let m = n[t][l];
      if (t === "day") {
        if (l - s > o) continue;
        m = this._matchDayValue(m, l - s, n, e);
      }
      if (m) return this[t] = l - s, i !== this[t] ? 2 : 1;
    }
    return 3;
  }
  recurse(e, t, n) {
    let s = this.year, a = n;
    for (; typeof a == "number"; ) {
      if (e.starYear && Math.abs(this.year - s) > 400) return null;
      a = this.recurseStep(e, t, a);
    }
    return a;
  }
  recurseStep(e, t, n) {
    if (n === 0 && !e.starYear) {
      if (this.year >= 0 && this.year < e.year.length && e.year[this.year] === 0) {
        let a = -1;
        for (let i = this.year + 1; i < e.year.length && i < 1e4; i++) if (e.year[i] === 1) {
          a = i;
          break;
        }
        if (a === -1) return null;
        this.year = a, this.month = 0, this.day = 1, this.hour = 0, this.minute = 0, this.second = 0, this.ms = 0;
      }
      if (this.year >= 1e4) return null;
    }
    let s = this.findNext(t, c[n][0], e, c[n][2]);
    if (s > 1) {
      let a = n + 1;
      for (; a < c.length; ) this[c[a][0]] = -c[a][2], a++;
      if (s === 3) {
        if (this[c[n][1]]++, this[c[n][0]] = -c[n][2], this.apply(), n === 0 && !e.starYear) {
          for (; this.year >= 0 && this.year < e.year.length && e.year[this.year] === 0 && this.year < 1e4; ) this.year++;
          if (this.year >= 1e4 || this.year >= e.year.length) return null;
        }
        return 0;
      } else if (this.apply()) return n - 1;
    }
    return n += 1, n >= c.length ? this : (e.starYear ? this.year >= 3e3 : this.year >= 1e4) ? null : n;
  }
  increment(e, t, n) {
    return this.instantMs = void 0, this.instantFields = void 0, this.second += t.interval !== void 0 && t.interval > 1 && n ? t.interval : 1, this.ms = 0, this.apply(), this.recurse(e, t, 0);
  }
  decrement(e, t, n = true) {
    this.instantMs = void 0, this.instantFields = void 0;
    let s = t.interval !== void 0 && t.interval >= 1;
    return (this.ms === 0 || s) && (this.second -= s && n ? t.interval : 1), this.ms = 0, this.apply(), this.year < 1 ? null : this.recurseBackward(e, t, 0);
  }
  recurseBackward(e, t, n) {
    let s = this.year, a = n;
    for (; typeof a == "number"; ) {
      if (e.starYear && Math.abs(this.year - s) > 400) return null;
      a = this.recurseBackwardStep(e, t, a);
    }
    return a;
  }
  recurseBackwardStep(e, t, n) {
    if (n === 0 && !e.starYear) {
      if (this.year >= 0 && this.year < e.year.length && e.year[this.year] === 0) {
        let a = -1;
        for (let i = this.year - 1; i >= 0; i--) if (e.year[i] === 1) {
          a = i;
          break;
        }
        if (a === -1) return null;
        this.year = a, this.month = 11, this.day = 31, this.hour = 23, this.minute = 59, this.second = 59, this.ms = 0;
      }
      if (this.year < 1) return null;
    }
    let s = this.findPrevious(t, c[n][0], e, c[n][2]);
    if (s > 1) {
      let a = n + 1;
      for (; a < c.length; ) {
        let i = c[a][0], o = c[a][2], u = this.getMaxPatternValue(i, e, o);
        this[i] = u, a++;
      }
      if (s === 3) {
        if (this[c[n][1]]--, n === 0) {
          let u = this.getLastDayOfMonth(this.year, this.month);
          this.day > u && (this.day = u);
        }
        if (n === 1) if (this.day <= 0) this.day = 1;
        else {
          let u = this.year, h = this.month;
          for (; h < 0; ) h += 12, u--;
          for (; h > 11; ) h -= 12, u++;
          let l = this.getLastDayOfMonth(u, h);
          this.day > l && (this.day = l);
        }
        this.apply();
        let i = c[n][0], o = c[n][2];
        if (this[i] = this.getMaxPatternValue(i, e, o), this.apply(), n === 0) {
          let u = c[1][2], h = this.getMaxPatternValue("day", e, u);
          h !== this.day && (this.day = h, this.hour = this.getMaxPatternValue("hour", e, c[2][2]), this.minute = this.getMaxPatternValue("minute", e, c[3][2]), this.second = this.getMaxPatternValue("second", e, c[4][2]));
        }
        if (n === 0 && !e.starYear) {
          for (; this.year >= 0 && this.year < e.year.length && e.year[this.year] === 0; ) this.year--;
          if (this.year < 1) return null;
        }
        return 0;
      } else if (this.apply()) return n - 1;
    }
    return n += 1, n >= c.length ? this : this.year < 1 ? null : n;
  }
  getMaxPatternValue(e, t, n) {
    let s = t[e].length - 1 - n;
    for (let a = t[e].length - 1; a >= 0; a--) if (t[e][a]) {
      s = a - n;
      break;
    }
    if (e === "day") {
      let a = this.getLastDayOfMonth(this.year, this.month);
      return t.lastWeekday || t.nearestWeekdays.some((i) => i) || t.lastDayOfMonth || !t.starDOW ? a : Math.min(s, a);
    }
    return s;
  }
  findPrevious(e, t, n, s) {
    return this._findMatch(e, t, n, s, -1);
  }
  getDate(e) {
    if (!e && typeof this.tz != "number") {
      let t = this.cachedInstant();
      if (t !== void 0) return new Date(t + (this.tz === void 0 ? this.ms : 0));
    }
    if (e || this.tz === void 0) {
      if (this.year >= 0 && this.year < 100) {
        let t = /* @__PURE__ */ new Date(0);
        return t.setFullYear(this.year, this.month, this.day), t.setHours(this.hour, this.minute, this.second, this.ms), t;
      }
      return new Date(this.year, this.month, this.day, this.hour, this.minute, this.second, this.ms);
    } else return typeof this.tz == "number" ? new Date(g(this.year, this.month, this.day, this.hour, this.minute - this.tz, this.second, this.ms)) : U(T(this.year, this.month + 1, this.day, this.hour, this.minute, this.second, this.tz), false);
  }
  getTime() {
    return this.getDate(false).getTime();
  }
  match(e, t) {
    if (!e.starYear && (this.year < 0 || this.year >= e.year.length || e.year[this.year] === 0)) return false;
    for (let n = 0; n < c.length; n++) {
      let s = c[n][0], a = c[n][2], i = this[s];
      if (i + a < 0 || i + a >= e[s].length) return false;
      let o = e[s][i + a];
      if (s === "day" && (o = this._matchDayValue(o, i, e, t)), !o) return false;
    }
    return true;
  }
};
function Z(r3) {
  r3 = { ...r3 }, delete r3.name, r3.legacyMode !== void 0 && r3.domAndDow === void 0 ? r3.domAndDow = !r3.legacyMode : r3.domAndDow === void 0 && (r3.domAndDow = false), r3.legacyMode = !r3.domAndDow;
  let e = (n, s) => n === void 0 ? s : n;
  if (r3.paused = e(r3.paused, false), r3.maxRuns = e(r3.maxRuns, 1 / 0), r3.catch = e(r3.catch, false), r3.unref = e(r3.unref, false), r3.mode = e(r3.mode, "auto"), r3.alternativeWeekdays = e(r3.alternativeWeekdays, false), r3.sloppyRanges = e(r3.sloppyRanges, false), r3.fixedTimeRule = e(r3.fixedTimeRule, "single-value"), r3.allowPast = e(r3.allowPast, false), r3.interval = r3.interval === void 0 ? 0 : parseInt(r3.interval.toString(), 10), r3.utcOffset = r3.utcOffset === void 0 ? void 0 : parseInt(r3.utcOffset.toString(), 10), r3.dayOffset = r3.dayOffset === void 0 ? 0 : parseInt(r3.dayOffset.toString(), 10), !["auto", "5-part", "6-part", "7-part", "5-or-6-parts", "6-or-7-parts"].includes(r3.mode)) throw new Error("CronOptions: mode must be one of 'auto', '5-part', '6-part', '7-part', '5-or-6-parts', or '6-or-7-parts'.");
  if (!["single-value", "no-wildcard"].includes(r3.fixedTimeRule)) throw new Error("CronOptions: fixedTimeRule must be one of 'single-value' or 'no-wildcard'.");
  r3.timezone === "" && (r3.timezone = void 0);
  let t = r3.timezone ?? r3.utcOffset;
  if (r3.startAt && (r3.startAt = V(new d(r3.startAt, t))), r3.stopAt && (r3.stopAt = V(new d(r3.stopAt, t))), r3.interval !== null) {
    if (isNaN(r3.interval)) throw new Error("CronOptions: Supplied value for interval is not a number");
    if (r3.interval < 0) throw new Error("CronOptions: Supplied value for interval can not be negative");
  }
  if (r3.utcOffset !== void 0) {
    if (isNaN(r3.utcOffset)) throw new Error("CronOptions: Invalid value passed for utcOffset, should be number representing minutes offset from UTC.");
    if (r3.utcOffset < -870 || r3.utcOffset > 870) throw new Error("CronOptions: utcOffset out of bounds.");
    if (r3.utcOffset !== void 0 && r3.timezone) throw new Error("CronOptions: Combining 'utcOffset' with 'timezone' is not allowed.");
  }
  if (r3.unref !== true && r3.unref !== false) throw new Error("CronOptions: Unref should be either true, false or undefined(false).");
  if (r3.dayOffset !== void 0 && r3.dayOffset !== 0 && isNaN(r3.dayOffset)) throw new Error("CronOptions: Invalid value passed for dayOffset, should be a number representing days to offset.");
  return r3;
}
function V(r3) {
  return r3.ms ? (r3.ms = 0, new d(new Date(r3.getTime() + 1e3), r3.tz)) : r3;
}
function w(r3) {
  return typeof r3 == "function";
}
function B(r3) {
  return w(r3);
}
function J(r3) {
  typeof Deno < "u" && typeof Deno.unrefTimer < "u" ? Deno.unrefTimer(r3) : r3 && typeof r3.unref < "u" && r3.unref();
}
var z = (r3) => (r3 < 10 ? "0" : "") + r3;
var E = { everyMinute: "Every minute", everySecond: "Every second", everyXMinutes: (r3) => `every ${r3} minutes`, everyXSeconds: (r3) => `every ${r3} seconds`, everyXHours: (r3) => `of every ${r3} hours`, everyXMonths: (r3) => `every ${r3} months`, everyXYears: (r3) => `every ${r3} years`, timeOfDay: (r3, e, t) => `${z(r3)}:${z(e)}` + (t === void 0 ? "" : `:${z(t)}`), atTime: (r3) => `At ${r3}`, atTimeAndEveryXSeconds: (r3, e) => `At ${r3}, every ${e} seconds`, atTimeAtSecond: (r3, e) => `At ${r3}, at second ${e}`, atPhrase: (r3) => `At ${r3}`, onPhrase: (r3) => `on ${r3}`, inPhrase: (r3) => `in ${r3}`, secondPhrase: (r3) => `second ${r3}`, minutePhrase: (r3) => `minute ${r3}`, minutePastEveryHourPhrase: (r3) => `${r3} past every hour`, hourPhrase: (r3) => `of hour ${r3}`, everyPastPhrase: (r3, e) => `${r3} past ${e}`, pastHourPhrase: (r3) => `hour ${r3}`, yearPhrase: (r3) => `year ${r3}`, dayPhrase: (r3) => `day ${r3}`, lastDayOfMonth: "the last day of the month", lastWeekdayOfMonth: "the last weekday of the month", weekdayNearestDay: (r3) => `the weekday nearest day ${r3}`, lastDayOfWeekOfMonth: (r3) => `the last ${r3} of the month`, nthDayOfWeekOfMonth: (r3, e) => `the ${r3}${["st", "nd", "rd"][r3 - 1] ?? "th"} ${e} of the month`, ifAlso: (r3) => `(if it is also ${r3})`, ifAlsoOneOf: (r3) => `(if it is also one of: ${r3})`, and: "and", serialAnd: ", and", or: "or", dayNames: ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"], monthNames: ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"] };
var ne = { everyMinute: "Varje minut", everySecond: "Varje sekund", everyXMinutes: (r3) => `var ${r3}:e minut`, everyXSeconds: (r3) => `var ${r3}:e sekund`, everyXHours: (r3) => `var ${r3}:e timme`, everyXMonths: (r3) => `var ${r3}:e m\xE5nad`, everyXYears: (r3) => `var ${r3}:e \xE5r`, timeOfDay: E.timeOfDay, atTime: (r3) => `Klockan ${r3}`, atTimeAndEveryXSeconds: (r3, e) => `Klockan ${r3}, var ${e}:e sekund`, atTimeAtSecond: (r3, e) => `Klockan ${r3}, p\xE5 sekund ${e}`, atPhrase: (r3) => `Vid ${r3}`, onPhrase: (r3) => `p\xE5 ${r3}`, inPhrase: (r3) => `i ${r3}`, secondPhrase: (r3) => `sekund ${r3}`, minutePhrase: (r3) => `minut ${r3}`, minutePastEveryHourPhrase: (r3) => `${r3} \xF6ver varje heltimme`, hourPhrase: (r3) => `timme ${r3}`, everyPastPhrase: (r3, e) => `${r3} under ${e}`, pastHourPhrase: (r3) => `timme ${r3}`, yearPhrase: (r3) => `\xE5r ${r3}`, dayPhrase: (r3) => `dag ${r3}`, lastDayOfMonth: "sista dagen i m\xE5naden", lastWeekdayOfMonth: "sista vardagen i m\xE5naden", weekdayNearestDay: (r3) => `vardagen n\xE4rmast dag ${r3}`, lastDayOfWeekOfMonth: (r3) => `sista ${r3} i m\xE5naden`, nthDayOfWeekOfMonth: (r3, e) => `${["f\xF6rsta", "andra", "tredje", "fj\xE4rde", "femte"][r3 - 1]} ${e} i m\xE5naden`, ifAlso: (r3) => `(om det ocks\xE5 \xE4r ${r3})`, ifAlsoOneOf: (r3) => `(om det ocks\xE5 \xE4r en av: ${r3})`, and: "och", serialAnd: " och", or: "eller", dayNames: ["s\xF6ndag", "m\xE5ndag", "tisdag", "onsdag", "torsdag", "fredag", "l\xF6rdag"], monthNames: ["januari", "februari", "mars", "april", "maj", "juni", "juli", "augusti", "september", "oktober", "november", "december"] };
function C(r3, e = 0, t = 0) {
  let n = [];
  for (let s = t; s < r3.length; s++) r3[s] && n.push(s + e);
  return n;
}
function k(r3, e, t, n) {
  if (r3.length < 3) return 0;
  let s = r3[1] - r3[0];
  if (s < 2) return 0;
  let a = e;
  for (; a < t; ) a += s;
  for (let i of r3) {
    if (i !== a) return 0;
    a += s;
  }
  return a > n ? s : 0;
}
function M(r3, e) {
  return r3.length < 2 ? r3[0] ?? "" : r3.length === 2 ? `${r3[0]} ${e.and} ${r3[1]}` : `${r3.slice(0, -1).join(", ")}${e.serialAnd} ${r3[r3.length - 1]}`;
}
function b(r3, e) {
  let t = [], n = 0;
  for (; n < r3.length; ) {
    let s = n;
    for (; s + 1 < r3.length && r3[s + 1] === r3[s] + 1; ) s++;
    if (s > n + 1) t.push(`${r3[n]}-${r3[s]}`);
    else for (let a = n; a <= s; a++) t.push(String(r3[a]));
    n = s + 1;
  }
  return M(t, e);
}
function se(r3, e) {
  let t = C(r3.second), n = C(r3.minute), s = C(r3.hour), a = t.length === 60, i = n.length === 60, o = s.length === 24, u = t.length === 1 && t[0] === 0, h = k(t, 0, 0, 59), l = k(n, 0, 0, 59), m = k(s, 0, 0, 23);
  if (a && i && o) return e.everySecond;
  if (u && i && o) return e.everyMinute;
  if (u && l && o) return e.atPhrase(e.everyXMinutes(l));
  if (!a && s.length === 1 && n.length === 1) {
    let y = e.timeOfDay(s[0], n[0]);
    return u ? e.atTime(y) : h ? e.atTimeAndEveryXSeconds(y, h) : t.length === 1 ? e.atTime(e.timeOfDay(s[0], n[0], t[0])) : e.atTimeAtSecond(y, b(t, e));
  }
  if ((u || a) && i && !o) {
    let y = a ? e.everySecond : e.everyMinute;
    return m ? `${y}, ${e.everyXHours(m)}` : e.everyPastPhrase(y, e.pastHourPhrase(b(s, e)));
  }
  let f = [];
  if (a ? f.push(e.everySecond) : u || f.push(h ? e.everyXSeconds(h) : e.secondPhrase(b(t, e))), l) f.push(e.everyXMinutes(l));
  else if (!i) {
    let y = e.minutePhrase(b(n, e));
    f.push(o ? e.minutePastEveryHourPhrase(y) : y);
  }
  return o || f.push(m ? e.everyXHours(m) : e.hourPhrase(b(s, e))), f.length === 0 ? e.everyMinute : f.length > 1 && f[0] === e.everySecond ? f.join(", ") : e.atPhrase(f.join(", "));
}
function K(r3, e) {
  let t = [], n = C(r3.day, 1);
  n.length && t.push(e.dayPhrase(b(n, e))), r3.lastDayOfMonth && t.push(e.lastDayOfMonth);
  let s = C(r3.nearestWeekdays, 1);
  return s.length && t.push(e.weekdayNearestDay(b(s, e))), r3.lastWeekday && t.push(e.lastWeekdayOfMonth), M(t, e);
}
function ie(r3, e) {
  let t = [], n = r3.dayOfWeek.slice(0, 7), s = (o) => M(e.dayNames.filter((u, h) => o(n[h])), e), a = s((o) => o !== 63 && (o & 32) !== 0);
  a && t.push(e.lastDayOfWeekOfMonth(a)), O.forEach((o, u) => {
    let h = s((l) => l !== 63 && (l & o) !== 0);
    h && t.push(e.nthDayOfWeekOfMonth(u + 1, h));
  });
  let i = s((o) => o === 63);
  return i && t.push(i), t;
}
function ae(r3, e, t) {
  if (r3.starDOM && r3.starDOW) return "";
  if (r3.starDOW) return t.onPhrase(K(r3, t));
  let n = ie(r3, t), s = M(n, t);
  if (r3.starDOM) return t.onPhrase(s);
  let a = t.onPhrase(K(r3, t));
  return e || r3.useAndLogic ? `${a} ${n.length > 1 ? t.ifAlsoOneOf(s) : t.ifAlso(s)}` : `${a} ${t.or} ${s}`;
}
function oe(r3, e) {
  let t = C(r3.month, 1);
  if (t.length === 12) return "";
  let n = k(t, 1, 1, 12);
  return n ? e.inPhrase(e.everyXMonths(n)) : e.inPhrase(M(t.map((s) => e.monthNames[s - 1]), e));
}
function ue(r3, e) {
  if (r3.starYear) return "";
  let t = C(r3.year, 0, 1);
  if (t.length === 9999) return "";
  let n = k(t, 0, 1, 9999);
  return n ? e.inPhrase(e.everyXYears(n)) : e.inPhrase(e.yearPhrase(b(t, e)));
}
function G(r3, e, t = E) {
  let n = [se(r3, t), ae(r3, e, t), oe(r3, t), ue(r3, t)].filter((s) => s).join(", ");
  return n ? n.charAt(0).toUpperCase() + n.slice(1) + "." : "";
}
var I = 1440 * 60 * 1e3;
var q = 30 * 1e3;
var S = [];
var Q = class {
  name;
  options;
  _states;
  fn;
  _startAtRoundingMs = 0;
  getTz() {
    return this.options.timezone ?? this.options.utcOffset;
  }
  applyDayOffset(e) {
    let t = this._offsetMs();
    return t ? new Date(e.getTime() + t) : e;
  }
  _offsetMs() {
    return (this.options.dayOffset ?? 0) * I;
  }
  get _startAt() {
    return this.options.startAt;
  }
  get _stopAt() {
    return this.options.stopAt;
  }
  _nextTarget(e, t) {
    let n = this._offsetMs(), s = this._next(this._shift(e), new Date(t.getTime() - n), { startAt: this._shift(this._startAt), stopAt: this._shift(this._stopAt) });
    return s ? this.applyDayOffset(s.getDate(false)) : null;
  }
  _previousTarget(e, t) {
    let n = this._toMs(e ?? t) - this._offsetMs(), s = this._previous(new Date(n), { startAt: this._shift(this._startAt), stopAt: this._shift(this._stopAt) });
    return s ? this.applyDayOffset(s.getDate(false)) : null;
  }
  _shift(e) {
    if (e != null) return new d(new Date(this._toMs(e) - this._offsetMs()), this.getTz());
  }
  constructor(e, t, n) {
    let s, a;
    if (w(t)) a = t;
    else if (typeof t == "object") s = t;
    else if (t !== void 0) throw new Error("Cron: Invalid argument passed for optionsIn. Should be one of function, or object (options).");
    if (w(n)) a = n;
    else if (typeof n == "object") s = n;
    else if (n !== void 0) throw new Error("Cron: Invalid argument passed for funcIn. Should be one of function, or object (options).");
    this.name = s?.name;
    let i = s?.startAt;
    this.options = Z(s), i && this._startAt && (this._startAtRoundingMs = this._startAt.getTime() - new d(i, this.getTz()).getTime());
    let o = !!e && (e instanceof Date || typeof e == "string" && e.indexOf(":") > 0);
    if (this._states = { kill: false, blocking: false, previousRun: void 0, currentRun: void 0, once: void 0, currentTimeout: void 0, maxRuns: s ? this.options.maxRuns : void 0, paused: this.options.paused, pattern: o ? new P("* * * * *", void 0, { mode: "auto" }) : new P(e, this.options.timezone, { mode: this.options.mode, alternativeWeekdays: this.options.alternativeWeekdays, sloppyRanges: this.options.sloppyRanges, fixedTimeRule: this.options.fixedTimeRule }) }, o && (this._states.once = new d(e, this.getTz())), this.name) {
      if (S.find((h) => h.name === this.name)) throw new Error("Cron: Tried to initialize new named job '" + this.name + "', but name already taken.");
      S.push(this);
    }
    return a !== void 0 && B(a) && (this.fn = a, this.schedule()), this;
  }
  nextRun(e) {
    return this._nextTarget(e, /* @__PURE__ */ new Date());
  }
  nextRuns(e, t) {
    this._states.maxRuns !== void 0 && e > this._states.maxRuns && (e = this._states.maxRuns);
    let n = t || this._states.currentRun || void 0;
    return this._enumerateRuns(e, n, "next");
  }
  previousRuns(e, t) {
    return this._enumerateRuns(e, t || void 0, "previous");
  }
  enumerate(e) {
    return new F(this, e);
  }
  _enumerateRuns(e, t, n) {
    let s = [], a = /* @__PURE__ */ new Date(), i = t;
    for (; e-- > 0; ) {
      let o = n === "next" ? this._nextTarget(i, a) : this._previousTarget(i, a);
      if (!o) break;
      s.push(o), i = o;
    }
    return s;
  }
  match(e) {
    if (this._states.once) {
      let n = new d(e, this.getTz());
      n.ms = 0;
      let s = new d(this._states.once, this.getTz());
      return s.ms = 0, n.getTime() === s.getTime();
    }
    let t = new d(e, this.getTz());
    return t.ms = 0, t.match(this._states.pattern, this.options);
  }
  getPattern() {
    if (!this._states.once) return this._states.pattern ? this._states.pattern.pattern : void 0;
  }
  describe(e = E) {
    if (!(this._states.once || !this._states.pattern)) return G(this._states.pattern, !!this.options.domAndDow, e);
  }
  getOnce() {
    return this._states.once ? this._states.once.getDate() : null;
  }
  isRunning() {
    return !this._states.paused && !this._states.kill && this.fn !== void 0 && this._nextTarget(this._states.currentRun, /* @__PURE__ */ new Date()) !== null;
  }
  isStopped() {
    return this._states.kill;
  }
  isBusy() {
    return this._states.blocking;
  }
  currentRun() {
    return this._states.currentRun ? this._states.currentRun.getDate() : null;
  }
  previousRun() {
    return this._states.previousRun ? this._states.previousRun.getDate() : null;
  }
  msToNext(e) {
    let t = /* @__PURE__ */ new Date(), n = this._nextTarget(e, t);
    return n ? n.getTime() - this._toMs(e ?? t) : null;
  }
  stop() {
    this._states.kill = true, this._states.currentTimeout && clearTimeout(this._states.currentTimeout);
    let e = S.indexOf(this);
    e >= 0 && S.splice(e, 1);
  }
  pause() {
    return this._states.paused = true, !this._states.kill;
  }
  resume() {
    return this._states.paused = false, !this._states.kill;
  }
  schedule(e) {
    return this._schedule(e);
  }
  _schedule(e, t) {
    if (e && this.fn) throw new Error("Cron: It is not allowed to schedule two functions using the same Croner instance.");
    e && (this.fn = e);
    let n = t ?? /* @__PURE__ */ new Date(), s = this._nextTarget(void 0, n), a = s ? s.getTime() - n.getTime() : null, i = this._states.currentRun;
    i && i.getTime() > n.getTime() && (i = void 0);
    let o = this._nextTarget(i, n);
    return a === null || isNaN(a) || o === null ? this : (a > q && (a = q), a < 0 && (a = this._states.paused ? 1e3 : 0), this._states.currentTimeout = setTimeout(() => this._checkTrigger(o), a), this._states.currentTimeout && this.options.unref && J(this._states.currentTimeout), this);
  }
  async _trigger(e = /* @__PURE__ */ new Date()) {
    this._states.blocking = true, this._states.currentRun = new d(e, this.getTz());
    try {
      if (this.options.catch) try {
        this.fn !== void 0 && await this.fn(this, this.options.context);
      } catch (t) {
        if (w(this.options.catch)) try {
          Promise.resolve(this.options.catch(t, this)).catch(() => {
          });
        } catch {
        }
      }
      else this.fn !== void 0 && await this.fn(this, this.options.context);
    } finally {
      this._states.previousRun = new d(e, this.getTz()), this._states.blocking = false;
    }
  }
  async trigger() {
    await this._trigger();
  }
  runsLeft() {
    return this._states.maxRuns;
  }
  _checkTrigger(e) {
    let t = /* @__PURE__ */ new Date(), n = !this._states.paused && t.getTime() >= e.getTime(), s = this._states.blocking && this.options.protect;
    n && !s ? (this._states.maxRuns !== void 0 && this._states.maxRuns--, this._trigger(t)) : n && s && w(this.options.protect) && setTimeout(() => this.options.protect(this), 0), this._schedule(void 0, n ? void 0 : t);
  }
  _next(e, t, n) {
    let s = n ? n.startAt : this._startAt, a = n ? n.stopAt : this._stopAt, i = !!e, o = !!(e || this._states.currentRun), u = false;
    !e && s && this.options.interval && (e = this._calculatePreviousRun(s, t), e && (o = true), u = !e);
    let h = e ?? t ?? /* @__PURE__ */ new Date(), l = this._toMs(h);
    e = new d(h, this.getTz()), s && l < s.getTime() && (e = u ? s : new d(new Date(s.getTime() - 1e3), this.getTz()), l = e.getTime());
    let m = this._states.once || new d(e, this.getTz());
    if (!u && m !== this._states.once && (m = this._findOccurrence(e, l, 1, o)), this._states.once) {
      let f = this._states.once.getTime(), y = l - f;
      if (s && f < s.getTime() - this._startAtRoundingMs || this._states.currentRun && this.applyDayOffset(this._states.once.getDate()).getTime() <= this._states.currentRun.getTime() || (i ? y >= 0 : y > 1e3 && !this.options.allowPast)) return null;
    }
    return m === null || this._states.maxRuns !== void 0 && this._states.maxRuns <= 0 || this._states.kill || a && m.getTime() >= a.getTime() ? null : m;
  }
  _previous(e, t) {
    let n = this._toMs(e ?? /* @__PURE__ */ new Date());
    if (t.stopAt && n > t.stopAt.getTime() && (n = t.stopAt.getTime()), this._states.once) return this._states.once.getTime() < n ? this._states.once : null;
    let s = this._findOccurrence(new d(new Date(n), this.getTz()), n, -1);
    return s === null || t.startAt && s.getTime() < t.startAt.getTime() ? null : s;
  }
  _toMs(e) {
    if (e instanceof Date) return e.getTime();
    let t = new d(e, this.getTz());
    return t.getTime() + (typeof t.tz == "string" ? t.ms : 0);
  }
  _findOccurrence(e, t, n, s = false) {
    let a = this.options.interval ?? 0;
    if (a > 1 && (n === -1 || s)) {
      t += (a - 1) * 1e3 * n;
      let m = new Date(t);
      if (isNaN(m.getTime()) || (e = new d(m, this.getTz()), !(e.year >= 1 && e.year <= 9999))) return null;
      s = false;
    }
    let i = this._walk(e, t, n, s), o = this.getTz();
    if (this._states.pattern.isFixedTime && n === 1 || typeof o == "number" || X(t, o) !== (n === 1 ? "earlier" : "later")) return i;
    let u = Math.floor(t / 1e3) * 1e3, h = n === 1 ? x(u, u + I, o) : x(u - I, u, o) - 1e3;
    if (i && (h - i.getTime()) * n > 0) return i;
    let l = this._walk(new d(new Date(h), o), h - n, n, false, true);
    return !i || !l ? i ?? l : (i.getTime() - l.getTime()) * n > 0 ? l : i;
  }
  _walk(e, t, n, s, a = false) {
    let i = this._states.pattern, o = (h, l) => n === 1 ? h.increment(i, this.options, l) : h.decrement(i, this.options, l), u = new d(e, this.getTz());
    for ((!a || !u.match(i, this.options)) && (u = o(u, s)); u; ) {
      let h = this._runAt(u, t, n);
      if (h) return new d(h, this.getTz());
      u = o(u, false);
    }
    return null;
  }
  _runAt(e, t, n) {
    let s = (f) => (f.getTime() - t) * n > 0, a = e.tz;
    if (typeof a == "number") {
      let f = e.getDate();
      return s(f) ? f : null;
    }
    let i = T(e.year, e.month + 1, e.day, e.hour, e.minute, e.second, a), o = R(i), u = this._states.pattern.isFixedTime;
    if (o.kind === "single") return s(o.date) ? o.date : null;
    if (o.kind === "ambiguous") {
      let { earlier: f, later: y } = o;
      return (u ? [f] : n === 1 ? [f, y] : [y, f]).find(s) ?? null;
    }
    if (!u) return null;
    let h = new Date(x(o.before.getTime(), o.after.getTime(), a)), l = p(h, a);
    return l.y === i.y && l.m === i.m && l.d === i.d && s(h) ? h : null;
  }
  _calculatePreviousRun(e, t) {
    let n = new d(t, this.getTz()).getTime();
    if (e.getTime() > n) return;
    let s = this.options.interval * 1e3, a = e;
    for (; a.getTime() + s <= n; ) {
      let i = this._findOccurrence(a, a.getTime(), 1, true);
      if (i === null || i.getTime() > n) break;
      a = i;
    }
    return a;
  }
};
var F = class {
  cron;
  cursor;
  now;
  done;
  initialMaxRuns;
  remainingRuns;
  constructor(e, t) {
    this.cron = e, this.initialMaxRuns = e.runsLeft() ?? 1 / 0, this.reset(t);
  }
  next() {
    if (this.done || this.remainingRuns <= 0) return this.done = true, { value: void 0, done: true };
    let e = this.cron._nextTarget(this.cursor, this.now);
    return e === null ? (this.done = true, { value: void 0, done: true }) : (this.cursor = e, this.remainingRuns--, { value: e, done: false });
  }
  peek() {
    return this.done || this.remainingRuns <= 0 ? null : this.cron._nextTarget(this.cursor, this.now);
  }
  reset(e) {
    this.cursor = e instanceof Date ? new Date(e.getTime()) : e ?? void 0, this.now = /* @__PURE__ */ new Date(), this.done = false, this.remainingRuns = this.initialMaxRuns;
  }
  [Symbol.iterator]() {
    return this;
  }
};
export {
  Q as Cron
};
