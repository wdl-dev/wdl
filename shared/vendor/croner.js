// node_modules/croner/dist/croner.js
function g(r3, e, t, n = 0, s = 0, i = 0, a = 0) {
  let u = r3 >= 0 && r3 < 100, o = Date.UTC(u ? r3 + 400 : r3, e, t, n, s, i, a);
  return u ? o - 126227808e5 : o;
}
function E(r3) {
  return g(r3.y, r3.m - 1, r3.d, r3.h, r3.i, r3.s);
}
function x(r3, e) {
  return r3.y === e.y && r3.m === e.m && r3.d === e.d && r3.h === e.h && r3.i === e.i && r3.s === e.s;
}
function z(r3) {
  let e = r3.substring(9);
  return /z/i.test(e) || e.includes("+") || e.includes("-");
}
function ne(r3, e) {
  let t = new Date(Date.parse(r3));
  if (isNaN(t)) throw new Error("Invalid ISO8601 passed to timezone parser.");
  let n = /^\s*([+-]\d{6}|\d{4})-(\d{2})-(\d{2})/.exec(r3);
  if (n && Number(n[3]) > new Date(g(Number(n[1]), Number(n[2]), 0)).getUTCDate()) throw new Error("Invalid ISO8601 passed to timezone parser.");
  if (z(r3)) return { tp: b(t.getUTCFullYear(), t.getUTCMonth() + 1, t.getUTCDate(), t.getUTCHours(), t.getUTCMinutes(), t.getUTCSeconds(), "Etc/UTC"), ms: t.getUTCMilliseconds() };
  let s = /^(\d{4}-\d{2}-\d{2})(?:[Tt ](\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?))?$/.exec(r3), i = s ? new Date(Date.parse(`${s[1]}T${s[2] ?? "00:00:00"}Z`)) : void 0;
  return i && !isNaN(i.getTime()) ? { tp: b(i.getUTCFullYear(), i.getUTCMonth() + 1, i.getUTCDate(), i.getUTCHours(), i.getUTCMinutes(), i.getUTCSeconds(), e), ms: i.getUTCMilliseconds() } : { tp: b(t.getFullYear(), t.getMonth() + 1, t.getDate(), t.getHours(), t.getMinutes(), t.getSeconds(), e), ms: t.getMilliseconds() };
}
function S(r3, e, t) {
  let { tp: n, ms: s } = ne(r3, e);
  return new Date(F(n, t).getTime() + s);
}
function F(r3, e) {
  let t = M(r3);
  if (t.kind === "single") return t.date;
  if (t.kind === "ambiguous") return t.earlier;
  if (e) throw new Error("Invalid date passed to fromTZ()");
  return t.after;
}
function M(r3) {
  let e = E(r3), t = (a) => I(new Date(a), r3.tz), n = e - t(e), s = p(new Date(n), r3.tz);
  if (x(s, r3)) {
    let a = E(s) - n, u = n - (t(n - X) - a);
    if (u < n && x(p(new Date(u), r3.tz), r3)) return { kind: "ambiguous", earlier: new Date(u), later: new Date(n) };
    let o = n + (a - t(n + X));
    return o > n && x(p(new Date(o), r3.tz), r3) ? { kind: "ambiguous", earlier: new Date(n), later: new Date(o) } : { kind: "single", date: new Date(n) };
  }
  let i = e - (E(s) - n);
  return x(p(new Date(i), r3.tz), r3) ? { kind: "single", date: new Date(i) } : { kind: "gap", before: new Date(Math.min(n, i)), after: new Date(Math.max(n, i)) };
}
var X = 3 * 36e5;
function I(r3, e) {
  return E(p(r3, e)) - (r3.getTime() - r3.getUTCMilliseconds());
}
function _(r3, e, t) {
  let n = I(new Date(r3), t);
  for (; e - r3 > 1e3; ) {
    let s = r3 + Math.floor((e - r3) / 2e3) * 1e3;
    I(new Date(s), t) === n ? r3 = s : e = s;
  }
  return e;
}
function Z(r3, e) {
  let t = M(p(new Date(r3), e));
  if (t.kind === "ambiguous") return r3 < t.later.getTime() ? "earlier" : "later";
}
var se = g(1, 0, 1);
var V = 864e5;
var B = /* @__PURE__ */ new Map();
function p(r3, e) {
  if (e === void 0) return b(r3.getFullYear(), r3.getMonth() + 1, r3.getDate(), r3.getHours(), r3.getMinutes(), r3.getSeconds());
  let t = B.get(e), n;
  try {
    t || (t = new Intl.DateTimeFormat("en-US", { timeZone: e, year: "numeric", month: "numeric", day: "numeric", hour: "numeric", minute: "numeric", second: "numeric", hour12: false }), B.set(e, t)), n = t.formatToParts(r3);
  } catch (a) {
    let u = a instanceof Error ? a.message : String(a);
    throw new RangeError(`toTZ: Invalid timezone '${e}' or date. Please provide a valid IANA timezone (e.g., 'America/New_York', 'Europe/Stockholm'). Original error: ${u}`);
  }
  let s = { year: 0, month: 0, day: 0, hour: 0, minute: 0, second: 0 };
  for (let a of n) (a.type === "year" || a.type === "month" || a.type === "day" || a.type === "hour" || a.type === "minute" || a.type === "second") && (s[a.type] = parseInt(a.value, 10));
  if (isNaN(s.year) || isNaN(s.month) || isNaN(s.day) || isNaN(s.hour) || isNaN(s.minute) || isNaN(s.second)) throw new Error(`toTZ: Failed to parse all date components from timezone '${e}'. This may indicate an invalid date or timezone configuration. Parsed components: ${JSON.stringify(s)}`);
  let i = r3.getTime() - se;
  return (i < -V || i < V && s.month === 12) && (s.year = 1 - s.year), s.hour === 24 && (s.hour = 0), { y: s.year, m: s.month, d: s.day, h: s.hour, i: s.minute, s: s.second, tz: e };
}
function b(r3, e, t, n, s, i, a) {
  return { y: r3, m: e, d: t, h: n, i: s, s: i, tz: a };
}
var ie = ["second", "minute", "hour", "day", "month", "dayOfWeek", "year"];
function W(r3, e, t) {
  return Object.assign(r3, { field: ie[e], value: t[e] });
}
var P = 32;
var T = 31 | P;
var R = [1, 2, 4, 8, 16];
var v = class r {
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
      let o;
      switch (this.mode) {
        case "5-part":
          o = 5;
          break;
        case "6-part":
          o = 6;
          break;
        case "7-part":
          o = 7;
          break;
        case "5-or-6-parts":
          o = [5, 6];
          break;
        case "6-or-7-parts":
          o = [6, 7];
          break;
        default:
          o = 0;
      }
      if (!(Array.isArray(o) ? o.includes(t) : t === o)) {
        let l = Array.isArray(o) ? o.join(" or ") : o.toString();
        throw new TypeError(`CronPattern: mode '${this.mode}' requires exactly ${l} parts, but pattern '${this.pattern}' has ${t} parts.`);
      }
    }
    e.length === 5 && e.unshift("0"), e.length === 6 && e.push("*");
    let n = e.slice(), s = (o, h) => {
      try {
        h();
      } catch (l) {
        throw W(l, o, n);
      }
    };
    if (this.pattern.indexOf("?") >= 0) for (let o = 0; o < e.length; o++) e[o] = e[o].replace(/\?/g, "*");
    if (this.starDOM = e[3].split(",")[0] === "*", e[3].toUpperCase().indexOf("L") >= 0) {
      let o = e[3].split(",");
      if (o.some((h) => h === "" || h.toUpperCase() !== "L" && h.toUpperCase() !== "LW" && /l/i.test(h))) throw W(new TypeError("CronPattern: Syntax error, L and LW have to be values of their own in day-of-month ('" + e[3] + "')."), 3, n);
      o.some((h) => h.toUpperCase() === "L") && (this.lastDayOfMonth = true), o.some((h) => h.toUpperCase() === "LW") && (this.lastWeekday = true), e[3] = o.filter((h) => !/^LW?$/i.test(h)).join(",");
    }
    if (e[6] == "*" && (this.starYear = true), e[4].length >= 3 && s(4, () => {
      e[4] = this.replaceAlpha(e[4], r.MONTH_NAMES);
    }), e[5].length >= 3) {
      let o = this.alternativeWeekdays ? r.DAY_NAMES_QUARTZ : r.DAY_NAMES;
      s(5, () => {
        e[5] = this.replaceAlpha(e[5], o);
      });
    }
    if (e[5].startsWith("+") && (this.useAndLogic = true, e[5] = e[5].substring(1), e[5] === "")) throw W(new TypeError("CronPattern: Day-of-week field cannot be empty after '+' modifier."), 5, n);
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
    this.throwAtIllegalCharacters(e, n), s(0, () => this.partToArray("second", e[0], 0, 1)), s(1, () => this.partToArray("minute", e[1], 0, 1)), s(2, () => this.partToArray("hour", e[2], 0, 1)), s(3, () => this.partToArray("day", e[3], -1, 1)), s(4, () => this.partToArray("month", e[4], -1, 1));
    let i = this.alternativeWeekdays ? -1 : 0;
    s(5, () => this.partToArray("dayOfWeek", e[5], i, T)), e[6] === "*" ? this.year = Array(1e4).fill(1) : (this.year = Array(1e4).fill(0), s(6, () => this.partToArray("year", e[6], 0, 1))), !this.alternativeWeekdays && this.dayOfWeek[7] && (this.dayOfWeek[0] = this.dayOfWeek[7]);
    let a = this.fixedTimeRule === "single-value", u = (o, h) => !o.includes("*") && !o.includes("/") && (!a || h.filter((l) => l).length === 1);
    this.isFixedTime = u(e[0], this.second) && u(e[1], this.minute) && u(e[2], this.hour);
  }
  partToArray(e, t, n, s) {
    let i = this[e];
    if (t === "" && !(e === "day" && (this.lastDayOfMonth || this.lastWeekday))) throw new TypeError("CronPattern: configuration entry " + e + " (" + t + ") is empty, check for trailing spaces.");
    if (t === "*") return i.fill(s);
    let a = t.split(",");
    if (a.length > 1) for (let u of a) this.partToArray(e, u, n, s);
    else t.includes("-") && t.includes("/") ? this.handleRangeWithStepping(t, e, n, s) : t.includes("-") ? this.handleRange(t, e, n, s) : t.includes("/") ? this.handleStepping(t, e, n, s) : t !== "" && this.handleNumber(t, e, n, s);
  }
  throwAtIllegalCharacters(e, t) {
    for (let n = 0; n < e.length; n++) if ((n === 3 ? /[^/*0-9,\-WwLl]+/ : n === 5 ? /[^/*0-9,\-#Ll]+/ : /[^/*0-9,\-]+/).test(e[n])) throw W(new TypeError("CronPattern: configuration entry " + n + " (" + e[n] + ") contains illegal characters."), n, t);
  }
  handleNumber(e, t, n, s) {
    let i = this.extractNth(e, t), a = e.toUpperCase().includes("W");
    if (t !== "day" && a) throw new TypeError("CronPattern: Nearest weekday modifier (W) only allowed in day-of-month.");
    a && (t = "nearestWeekdays");
    let u = a ? i[0].replace(/W$/i, "") : i[0], o = r.toNumber(u) + n;
    if (isNaN(o)) {
      let h = t === "nearestWeekdays" ? "day" : t;
      throw new TypeError("CronPattern: " + h + " is not a number: '" + e + "'");
    }
    this.setPart(t, o, i[1] || s);
  }
  validatePartIndex(e, t) {
    if (e === "dayOfWeek") {
      if (t === 7 && !this.alternativeWeekdays && (t = 0), t < 0 || t > 6) throw new RangeError("CronPattern: Invalid value for " + this.writtenValue(e, t));
      return t;
    }
    if (e === "second" || e === "minute") {
      if (t < 0 || t >= 60) throw new RangeError("CronPattern: Invalid value for " + this.writtenValue(e, t));
    } else if (e === "hour") {
      if (t < 0 || t >= 24) throw new RangeError("CronPattern: Invalid value for " + this.writtenValue(e, t));
    } else if (e === "day" || e === "nearestWeekdays") {
      if (t < 0 || t >= 31) throw new RangeError("CronPattern: Invalid value for " + this.writtenValue(e, t));
    } else if (e === "month") {
      if (t < 0 || t >= 12) throw new RangeError("CronPattern: Invalid value for " + this.writtenValue(e, t));
    } else if (e === "year" && (t < 1 || t >= 1e4)) throw new RangeError("CronPattern: Invalid value for " + this.writtenValue(e, t) + " (supported range: 1-9999)");
    return t;
  }
  writtenValue(e, t) {
    switch (e) {
      case "day":
      case "month":
        return e + ": " + (t + 1);
      case "nearestWeekdays":
        return "day: " + (t + 1) + "W";
      case "dayOfWeek":
        return e + ": " + (this.alternativeWeekdays ? t + 1 : t);
      default:
        return e + ": " + t;
    }
  }
  setPart(e, t, n) {
    if (!Object.prototype.hasOwnProperty.call(this, e)) throw new TypeError("CronPattern: Invalid part specified: " + e);
    let s = this.validatePartIndex(e, t);
    if (e === "dayOfWeek") {
      this.setNthWeekdayOfMonth(s, n);
      return;
    }
    this[e][s] = n;
  }
  static toNumber(e) {
    return /^\d+$/.test(e) ? parseInt(e, 10) : NaN;
  }
  validateNotNaN(e, t) {
    if (isNaN(e)) throw new TypeError(t);
  }
  validateRange(e, t, n, s, i) {
    if (e > t) throw new TypeError("CronPattern: From value is larger than to value: '" + i + "'");
    if (n !== void 0) {
      if (n === 0) throw new TypeError("CronPattern: Syntax error, illegal stepping: 0");
      let a = s === "year" ? this[s].length - 1 : this[s].length;
      if (n > a) throw new TypeError("CronPattern: Syntax error, steps cannot be greater than maximum value of part (" + a + ")");
    }
  }
  rangeEnd(e, t, n) {
    return n === "dayOfWeek" && this.alternativeWeekdays && e > t && e >= 0 && e <= 6 && t >= 0 && t <= 6 ? t + 7 : t;
  }
  handleRangeWithStepping(e, t, n, s) {
    if (e.toUpperCase().includes("W")) throw new TypeError("CronPattern: Syntax error, W is not allowed in ranges with stepping.");
    let i = this.extractNth(e, t), a = i[0].match(/^(\d+)-(\d+)\/(\d+)$/);
    if (a === null) throw new TypeError("CronPattern: Syntax error, illegal range with stepping: '" + e + "'");
    let [, u, o, h] = a, l = parseInt(u, 10) + n, d = parseInt(o, 10) + n, y = parseInt(h, 10);
    this.validateNotNaN(l, "CronPattern: Syntax error, illegal lower range (NaN)"), this.validateNotNaN(d, "CronPattern: Syntax error, illegal upper range (NaN)"), this.validateNotNaN(y, "CronPattern: Syntax error, illegal stepping: (NaN)");
    let m = this.rangeEnd(l, d, t);
    this.validateRange(l, m, y, t, e), this.validatePartIndex(t, l), this.validatePartIndex(t, d);
    for (let D = l; D <= m; D += y) this.setPart(t, m > d ? D % 7 : D, i[1] || s);
  }
  extractNth(e, t) {
    let n = e, s;
    if (n.includes("#")) {
      if (t !== "dayOfWeek") throw new Error("CronPattern: nth (#) only allowed in day-of-week field");
      let i = n.split("#");
      if (i.length !== 2 || i[1] === "") throw new TypeError("CronPattern: Syntax error, illegal nth weekday: '" + e + "'");
      n = i[0], s = i[1];
    } else if (n.toUpperCase().endsWith("L")) {
      if (t !== "dayOfWeek") throw new Error("CronPattern: L modifier only allowed in day-of-week field (use L alone for day-of-month)");
      s = "L", n = n.slice(0, -1);
    }
    return [n, s];
  }
  handleRange(e, t, n, s) {
    if (e.toUpperCase().includes("W")) throw new TypeError("CronPattern: Syntax error, W is not allowed in a range.");
    let i = this.extractNth(e, t), a = i[0].split("-");
    if (a.length !== 2) throw new TypeError("CronPattern: Syntax error, illegal range: '" + e + "'");
    let u = r.toNumber(a[0]) + n, o = r.toNumber(a[1]) + n;
    this.validateNotNaN(u, "CronPattern: Syntax error, illegal lower range (NaN)"), this.validateNotNaN(o, "CronPattern: Syntax error, illegal upper range (NaN)");
    let h = this.rangeEnd(u, o, t);
    this.validateRange(u, h, void 0, t, e);
    for (let l = u; l <= h; l++) this.setPart(t, h > o ? l % 7 : l, i[1] || s);
  }
  handleStepping(e, t, n, s) {
    if (e.toUpperCase().includes("W")) throw new TypeError("CronPattern: Syntax error, W is not allowed in parts with stepping.");
    let i = this.extractNth(e, t), a = i[0].split("/");
    if (a.length !== 2) throw new TypeError("CronPattern: Syntax error, illegal stepping: '" + e + "'");
    if (this.sloppyRanges) a[0] === "" && (a[0] = "*");
    else {
      if (a[0] === "") throw new TypeError("CronPattern: Syntax error, stepping with missing prefix ('" + e + "') is not allowed. Use wildcard (*/step) or range (min-max/step) instead.");
      if (a[0] !== "*") throw new TypeError("CronPattern: Syntax error, stepping with numeric prefix ('" + e + "') is not allowed. Use wildcard (*/step) or range (min-max/step) instead.");
    }
    let u = a[0] === "*", o = 0;
    u || (o = r.toNumber(a[0]) + n, this.validateNotNaN(o, "CronPattern: Syntax error, illegal stepping start (NaN)"));
    let h = r.toNumber(a[1]);
    if (this.validateNotNaN(h, "CronPattern: Syntax error, illegal stepping: (NaN)"), this.validateRange(0, this[t].length - 1, h, t, e), u) t === "year" && (o = h);
    else {
      if (t === "dayOfWeek" && !this.alternativeWeekdays && o === 7) {
        this.setPart(t, 7, i[1] || s);
        return;
      }
      o = this.validatePartIndex(t, o);
    }
    for (let l = o; l < this[t].length; l += h) this.setPart(t, l, i[1] || s);
  }
  replaceAlpha(e, t) {
    let n = e;
    for (let [s, i] of Object.entries(t)) n = n.replace(new RegExp(s, "gi"), (a, u, o) => {
      let h = u + a.length - 3, l = o.charAt(h - 1), d = o.charAt(h + 3);
      if (/[a-z\d/#]/i.test(l) || /[a-km-z\d]/i.test(d)) throw new TypeError(`CronPattern: Syntax error, a month or day name has to stand alone ('${e}').`);
      return a.charAt(0) === "-" && /(^|[^a-z\d])sun$/i.test(o.slice(0, u)) ? "-0" : i;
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
    if (typeof t != "number" && t.toUpperCase() === "L") this.dayOfWeek[e] = this.dayOfWeek[e] | P;
    else if (t === T) this.dayOfWeek[e] = T;
    else if (t < 6 && t > 0) this.dayOfWeek[e] = this.dayOfWeek[e] | R[t - 1];
    else throw new TypeError(`CronPattern: nth weekday out of range, should be 1-5 or L. Value: ${t}, Type: ${typeof t}`);
  }
};
var ae = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
var f = [["month", "year", 0], ["day", "month", -1], ["hour", "day", 0], ["minute", "hour", 0], ["second", "minute", 0]];
var c = class r2 {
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
    return t !== 1 ? ae[t] : new Date(g(e, t + 1, 0)).getUTCDate();
  }
  getLastWeekday(e, t) {
    let n = this.getLastDayOfMonth(e, t), i = new Date(g(e, t, n)).getUTCDay();
    return i === 0 ? n - 2 : i === 6 ? n - 1 : n;
  }
  getNearestWeekday(e, t, n) {
    let s = this.getLastDayOfMonth(e, t);
    if (n > s) return -1;
    let a = new Date(g(e, t, n)).getUTCDay();
    return a === 0 ? n === s ? n - 2 : n + 1 : a === 6 ? n === 1 ? n + 2 : n - 1 : n;
  }
  isNthWeekdayOfMonth(e, t, n, s) {
    let a = new Date(g(e, t, n)).getUTCDay(), u = 0;
    for (let o = 1; o <= n; o++) new Date(g(e, t, o)).getUTCDay() === a && u++;
    if (s & T && R[u - 1] & s) return true;
    if (s & P) {
      let o = this.getLastDayOfMonth(e, t);
      for (let h = n + 1; h <= o; h++) if (new Date(g(e, t, h)).getUTCDay() === a) return false;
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
    let { year: t, month: n, day: s, hour: i, minute: a, second: u } = this;
    this.instantFields = [t, n, s, i, a, u, this.tz];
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
      if (z(e)) return this.fromDate(S(e));
      let t = S(e, "Etc/UTC");
      this.ms = t.getUTCMilliseconds(), this.second = t.getUTCSeconds(), this.minute = t.getUTCMinutes(), this.hour = t.getUTCHours(), this.day = t.getUTCDate(), this.month = t.getUTCMonth(), this.year = t.getUTCFullYear(), this.apply();
    } else return this.fromDate(S(e, this.tz));
  }
  findNext(e, t, n, s) {
    return this._findMatch(e, t, n, s, 1);
  }
  _matchDayValue(e, t, n, s) {
    let i = e;
    if (!i) {
      for (let a = 0; a < n.nearestWeekdays.length; a++) if (n.nearestWeekdays[a]) {
        let u = this.getNearestWeekday(this.year, this.month, a + 1);
        if (u !== -1 && u === t) {
          i = 1;
          break;
        }
      }
    }
    if (n.lastWeekday) {
      let a = this.getLastWeekday(this.year, this.month);
      t === a && (i = 1);
    }
    if (n.lastDayOfMonth) {
      let a = this.getLastDayOfMonth(this.year, this.month);
      t === a && (i = 1);
    }
    if (!n.starDOW) {
      let a = new Date(g(this.year, this.month, 1, 0, 0, 0, 0)).getUTCDay(), u = n.dayOfWeek[(a + (t - 1)) % 7];
      u && u & T && (u = this.isNthWeekdayOfMonth(this.year, this.month, t, u) ? 1 : 0), n.useAndLogic ? i = i && u : !s.domAndDow && !n.starDOM ? i = i || u : i = i && u;
    }
    return i;
  }
  _findMatch(e, t, n, s, i) {
    let a = this[t], u = t === "day" ? this.getLastDayOfMonth(this.year, this.month) : 0, o = this[t] + s, h = i === 1 ? (l) => l < n[t].length : (l) => l >= 0;
    for (let l = o; h(l); l += i) {
      let d = n[t][l];
      if (t === "day") {
        if (l - s > u) continue;
        d = this._matchDayValue(d, l - s, n, e);
      }
      if (d) return this[t] = l - s, a !== this[t] ? 2 : 1;
    }
    return 3;
  }
  recurse(e, t, n) {
    let s = this.year, i = n;
    for (; typeof i == "number"; ) {
      if (e.starYear && Math.abs(this.year - s) > 400) return null;
      i = this.recurseStep(e, t, i);
    }
    return i;
  }
  recurseStep(e, t, n) {
    if (n === 0 && !e.starYear) {
      if (this.year >= 0 && this.year < e.year.length && e.year[this.year] === 0) {
        let i = -1;
        for (let a = this.year + 1; a < e.year.length && a < 1e4; a++) if (e.year[a] === 1) {
          i = a;
          break;
        }
        if (i === -1) return null;
        this.year = i, this.month = 0, this.day = 1, this.hour = 0, this.minute = 0, this.second = 0, this.ms = 0;
      }
      if (this.year >= 1e4) return null;
    }
    let s = this.findNext(t, f[n][0], e, f[n][2]);
    if (s > 1) {
      let i = n + 1;
      for (; i < f.length; ) this[f[i][0]] = -f[i][2], i++;
      if (s === 3) {
        if (this[f[n][1]]++, this[f[n][0]] = -f[n][2], this.apply(), n === 0 && !e.starYear) {
          for (; this.year >= 0 && this.year < e.year.length && e.year[this.year] === 0 && this.year < 1e4; ) this.year++;
          if (this.year >= 1e4 || this.year >= e.year.length) return null;
        }
        return 0;
      } else if (this.apply()) return n - 1;
    }
    return n += 1, n >= f.length ? this : this.year >= 1e4 ? null : n;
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
    let s = this.year, i = n;
    for (; typeof i == "number"; ) {
      if (e.starYear && Math.abs(this.year - s) > 400) return null;
      i = this.recurseBackwardStep(e, t, i);
    }
    return i;
  }
  recurseBackwardStep(e, t, n) {
    if (n === 0 && !e.starYear) {
      if (this.year >= 0 && this.year < e.year.length && e.year[this.year] === 0) {
        let i = -1;
        for (let a = this.year - 1; a >= 0; a--) if (e.year[a] === 1) {
          i = a;
          break;
        }
        if (i === -1) return null;
        this.year = i, this.month = 11, this.day = 31, this.hour = 23, this.minute = 59, this.second = 59, this.ms = 0;
      }
      if (this.year < 1) return null;
    }
    let s = this.findPrevious(t, f[n][0], e, f[n][2]);
    if (s > 1) {
      let i = n + 1;
      for (; i < f.length; ) {
        let a = f[i][0], u = f[i][2], o = this.getMaxPatternValue(a, e, u);
        this[a] = o, i++;
      }
      if (s === 3) {
        if (this[f[n][1]]--, n === 0) {
          let o = this.getLastDayOfMonth(this.year, this.month);
          this.day > o && (this.day = o);
        }
        if (n === 1) if (this.day <= 0) this.day = 1;
        else {
          let o = this.year, h = this.month;
          for (; h < 0; ) h += 12, o--;
          for (; h > 11; ) h -= 12, o++;
          let l = this.getLastDayOfMonth(o, h);
          this.day > l && (this.day = l);
        }
        this.apply();
        let a = f[n][0], u = f[n][2];
        if (this[a] = this.getMaxPatternValue(a, e, u), this.apply(), n === 0) {
          let o = f[1][2], h = this.getMaxPatternValue("day", e, o);
          h !== this.day && (this.day = h, this.hour = this.getMaxPatternValue("hour", e, f[2][2]), this.minute = this.getMaxPatternValue("minute", e, f[3][2]), this.second = this.getMaxPatternValue("second", e, f[4][2]));
        }
        if (n === 0 && !e.starYear) {
          for (; this.year >= 0 && this.year < e.year.length && e.year[this.year] === 0; ) this.year--;
          if (this.year < 1) return null;
        }
        return 0;
      } else if (this.apply()) return n - 1;
    }
    return n += 1, n >= f.length ? this : this.year < 1 ? null : n;
  }
  getMaxPatternValue(e, t, n) {
    let s = t[e].length - 1 - n;
    for (let i = t[e].length - 1; i >= 0; i--) if (t[e][i]) {
      s = i - n;
      break;
    }
    if (e === "day") {
      let i = this.getLastDayOfMonth(this.year, this.month);
      return t.lastWeekday || t.nearestWeekdays.some((a) => a) || t.lastDayOfMonth || !t.starDOW ? i : Math.min(s, i);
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
    } else return typeof this.tz == "number" ? new Date(g(this.year, this.month, this.day, this.hour, this.minute - this.tz, this.second, this.ms)) : F(b(this.year, this.month + 1, this.day, this.hour, this.minute, this.second, this.tz), false);
  }
  getTime() {
    return this.getDate(false).getTime();
  }
  match(e, t) {
    if (!e.starYear && (this.year < 0 || this.year >= e.year.length || e.year[this.year] === 0)) return false;
    for (let n = 0; n < f.length; n++) {
      let s = f[n][0], i = f[n][2], a = this[s];
      if (a + i < 0 || a + i >= e[s].length) return false;
      let u = e[s][a + i];
      if (s === "day" && (u = this._matchDayValue(u, a, e, t)), !u) return false;
    }
    return true;
  }
};
function L(r3) {
  r3 = { ...r3 }, delete r3.name, r3.legacyMode !== void 0 && r3.domAndDow === void 0 ? r3.domAndDow = !r3.legacyMode : r3.domAndDow === void 0 && (r3.domAndDow = false), r3.legacyMode = !r3.domAndDow;
  let e = (n, s) => n === void 0 ? s : n;
  if (r3.paused = e(r3.paused, false), r3.maxRuns = e(r3.maxRuns, 1 / 0), r3.catch = e(r3.catch, false), r3.unref = e(r3.unref, false), r3.mode = e(r3.mode, "auto"), r3.alternativeWeekdays = e(r3.alternativeWeekdays, false), r3.sloppyRanges = e(r3.sloppyRanges, false), r3.fixedTimeRule = e(r3.fixedTimeRule, "single-value"), r3.allowPast = e(r3.allowPast, false), r3.interval = r3.interval === void 0 ? 0 : parseInt(r3.interval.toString(), 10), r3.utcOffset = r3.utcOffset === void 0 ? void 0 : parseInt(r3.utcOffset.toString(), 10), r3.dayOffset = r3.dayOffset === void 0 ? 0 : parseInt(r3.dayOffset.toString(), 10), !["auto", "5-part", "6-part", "7-part", "5-or-6-parts", "6-or-7-parts"].includes(r3.mode)) throw new Error("CronOptions: mode must be one of 'auto', '5-part', '6-part', '7-part', '5-or-6-parts', or '6-or-7-parts'.");
  if (!["single-value", "no-wildcard"].includes(r3.fixedTimeRule)) throw new Error("CronOptions: fixedTimeRule must be one of 'single-value' or 'no-wildcard'.");
  r3.timezone === "" && (r3.timezone = void 0);
  let t = r3.timezone ?? r3.utcOffset;
  if (r3.startAt && (r3.startAt = J(new c(r3.startAt, t))), r3.stopAt && (r3.stopAt = J(new c(r3.stopAt, t))), r3.interval !== null) {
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
function J(r3) {
  return r3.ms ? (r3.ms = 0, new c(new Date(r3.getTime() + 1e3), r3.tz)) : r3;
}
function k(r3) {
  return typeof r3 == "function";
}
function K(r3) {
  return k(r3);
}
function G(r3) {
  typeof Deno < "u" && typeof Deno.unrefTimer < "u" ? Deno.unrefTimer(r3) : r3 && typeof r3.unref < "u" && r3.unref();
}
var Y = (r3) => (r3 < 10 ? "0" : "") + r3;
var $ = { everyMinute: "Every minute", everySecond: "Every second", everyXMinutes: (r3) => `every ${r3} minutes`, everyXSeconds: (r3) => `every ${r3} seconds`, everyXHours: (r3) => `of every ${r3} hours`, everyXMonths: (r3) => `every ${r3} months`, everyXYears: (r3) => `every ${r3} years`, timeOfDay: (r3, e, t) => `${Y(r3)}:${Y(e)}` + (t === void 0 ? "" : `:${Y(t)}`), atTime: (r3) => `At ${r3}`, atTimeAndEveryXSeconds: (r3, e) => `At ${r3}, every ${e} seconds`, atTimeAtSecond: (r3, e) => `At ${r3}, at second ${e}`, atPhrase: (r3) => `At ${r3}`, onPhrase: (r3) => `on ${r3}`, inPhrase: (r3) => `in ${r3}`, secondPhrase: (r3) => `second ${r3}`, minutePhrase: (r3) => `minute ${r3}`, minutePastEveryHourPhrase: (r3) => `${r3} past every hour`, hourPhrase: (r3) => `of hour ${r3}`, everyPastPhrase: (r3, e) => `${r3} past ${e}`, pastHourPhrase: (r3) => `hour ${r3}`, yearPhrase: (r3) => `year ${r3}`, dayPhrase: (r3) => `day ${r3}`, lastDayOfMonth: "the last day of the month", lastWeekdayOfMonth: "the last weekday of the month", weekdayNearestDay: (r3) => `the weekday nearest day ${r3}`, lastDayOfWeekOfMonth: (r3) => `the last ${r3} of the month`, nthDayOfWeekOfMonth: (r3, e) => `the ${r3}${["st", "nd", "rd"][r3 - 1] ?? "th"} ${e} of the month`, ifAlso: (r3) => `(if it is also ${r3})`, ifAlsoOneOf: (r3) => `(if it is also one of: ${r3})`, and: "and", serialAnd: ", and", or: "or", dayNames: ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"], monthNames: ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"] };
var O = (r3) => `${r3}:${(r3 % 10 === 1 || r3 % 10 === 2) && r3 % 100 !== 11 && r3 % 100 !== 12 ? "a" : "e"}`;
var oe = { everyMinute: "Varje minut", everySecond: "Varje sekund", everyXMinutes: (r3) => `var ${O(r3)} minut`, everyXSeconds: (r3) => `var ${O(r3)} sekund`, everyXHours: (r3) => `var ${O(r3)} timme`, everyXMonths: (r3) => `var ${O(r3)} m\xE5nad`, everyXYears: (r3) => `var ${O(r3)} \xE5r`, timeOfDay: $.timeOfDay, atTime: (r3) => `Klockan ${r3}`, atTimeAndEveryXSeconds: (r3, e) => `Klockan ${r3}, var ${O(e)} sekund`, atTimeAtSecond: (r3, e) => `Klockan ${r3}, p\xE5 sekund ${e}`, atPhrase: (r3) => `Vid ${r3}`, onPhrase: (r3) => `p\xE5 ${r3}`, inPhrase: (r3) => `i ${r3}`, secondPhrase: (r3) => `sekund ${r3}`, minutePhrase: (r3) => `minut ${r3}`, minutePastEveryHourPhrase: (r3) => `${r3} \xF6ver varje heltimme`, hourPhrase: (r3) => `timme ${r3}`, everyPastPhrase: (r3, e) => `${r3} under ${e}`, pastHourPhrase: (r3) => `timme ${r3}`, yearPhrase: (r3) => `\xE5r ${r3}`, dayPhrase: (r3) => `dag ${r3}`, lastDayOfMonth: "sista dagen i m\xE5naden", lastWeekdayOfMonth: "sista vardagen i m\xE5naden", weekdayNearestDay: (r3) => `vardagen n\xE4rmast dag ${r3}`, lastDayOfWeekOfMonth: (r3) => `sista ${r3} i m\xE5naden`, nthDayOfWeekOfMonth: (r3, e) => `${["f\xF6rsta", "andra", "tredje", "fj\xE4rde", "femte"][r3 - 1]} ${e} i m\xE5naden`, ifAlso: (r3) => `(om det ocks\xE5 \xE4r ${r3})`, ifAlsoOneOf: (r3) => `(om det ocks\xE5 \xE4r en av: ${r3})`, and: "och", serialAnd: " och", or: "eller", dayNames: ["s\xF6ndag", "m\xE5ndag", "tisdag", "onsdag", "torsdag", "fredag", "l\xF6rdag"], monthNames: ["januari", "februari", "mars", "april", "maj", "juni", "juli", "augusti", "september", "oktober", "november", "december"] };
function w(r3, e = 0, t = 0) {
  let n = [];
  for (let s = t; s < r3.length; s++) r3[s] && n.push(s + e);
  return n;
}
function N(r3, e, t, n) {
  if (r3.length < 3) return 0;
  let s = r3[1] - r3[0];
  if (s < 2) return 0;
  let i = e;
  for (; i < t; ) i += s;
  for (let a of r3) {
    if (a !== i) return 0;
    i += s;
  }
  return i > n ? s : 0;
}
function A(r3, e) {
  return r3.length < 2 ? r3[0] ?? "" : r3.length === 2 ? `${r3[0]} ${e.and} ${r3[1]}` : `${r3.slice(0, -1).join(", ")}${e.serialAnd} ${r3[r3.length - 1]}`;
}
function C(r3, e) {
  let t = [], n = 0;
  for (; n < r3.length; ) {
    let s = n;
    for (; s + 1 < r3.length && r3[s + 1] === r3[s] + 1; ) s++;
    if (s > n + 1) t.push(`${r3[n]}-${r3[s]}`);
    else for (let i = n; i <= s; i++) t.push(String(r3[i]));
    n = s + 1;
  }
  return A(t, e);
}
function ue(r3, e) {
  let t = w(r3.second), n = w(r3.minute), s = w(r3.hour), i = t.length === 60, a = n.length === 60, u = s.length === 24, o = t.length === 1 && t[0] === 0, h = N(t, 0, 0, 59), l = N(n, 0, 0, 59), d = N(s, 0, 0, 23);
  if (i && a && u) return e.everySecond;
  if (o && a && u) return e.everyMinute;
  if (o && l && u) return e.atPhrase(e.everyXMinutes(l));
  if (!i && s.length === 1 && n.length === 1) {
    let m = e.timeOfDay(s[0], n[0]);
    return o ? e.atTime(m) : h ? e.atTimeAndEveryXSeconds(m, h) : t.length === 1 ? e.atTime(e.timeOfDay(s[0], n[0], t[0])) : e.atTimeAtSecond(m, C(t, e));
  }
  if ((o || i) && a && !u) {
    let m = i ? e.everySecond : e.everyMinute;
    return d ? `${m}, ${e.everyXHours(d)}` : e.everyPastPhrase(m, e.pastHourPhrase(C(s, e)));
  }
  let y = [];
  if (i ? y.push(e.everySecond) : o || y.push(h ? e.everyXSeconds(h) : e.secondPhrase(C(t, e))), l) y.push(e.everyXMinutes(l));
  else if (!a) {
    let m = e.minutePhrase(C(n, e));
    y.push(u ? e.minutePastEveryHourPhrase(m) : m);
  }
  return u || y.push(d ? e.everyXHours(d) : e.hourPhrase(C(s, e))), y.length === 0 ? e.everyMinute : y.length > 1 && y[0] === e.everySecond ? y.join(", ") : e.atPhrase(y.join(", "));
}
function q(r3, e) {
  let t = [], n = w(r3.day, 1);
  n.length && t.push(e.dayPhrase(C(n, e))), r3.lastDayOfMonth && t.push(e.lastDayOfMonth);
  let s = w(r3.nearestWeekdays, 1);
  return s.length && t.push(e.weekdayNearestDay(C(s, e))), r3.lastWeekday && t.push(e.lastWeekdayOfMonth), A(t, e);
}
function he(r3, e) {
  let t = [], n = r3.dayOfWeek.slice(0, 7), s = (u) => A(e.dayNames.filter((o, h) => u(n[h])), e), i = s((u) => u !== T && (u & P) !== 0);
  i && t.push(e.lastDayOfWeekOfMonth(i)), R.forEach((u, o) => {
    let h = s((l) => l !== T && (l & u) !== 0);
    h && t.push(e.nthDayOfWeekOfMonth(o + 1, h));
  });
  let a = s((u) => u === T);
  return a && t.push(a), t;
}
function le(r3, e, t) {
  if (r3.starDOM && r3.starDOW) return "";
  if (r3.starDOW) return t.onPhrase(q(r3, t));
  let n = he(r3, t), s = A(n, t);
  if (r3.starDOM) return t.onPhrase(s);
  let i = t.onPhrase(q(r3, t));
  if (e || r3.useAndLogic) {
    let o = n.length > 1 || r3.dayOfWeek.slice(0, 7).filter((h) => h).length > 1;
    return `${i} ${o ? t.ifAlsoOneOf(s) : t.ifAlso(s)}`;
  }
  let a = r3.day.filter(Boolean).length + r3.nearestWeekdays.filter(Boolean).length + Number(r3.lastDayOfMonth) + Number(r3.lastWeekday), u = n.length > 1 || r3.dayOfWeek.slice(0, 7).filter(Boolean).length > 1;
  return a > 1 || u ? `${i}, ${t.and} ${t.onPhrase(s)}` : `${i} ${t.or} ${s}`;
}
function de(r3, e) {
  let t = w(r3.month, 1);
  if (t.length === 12) return "";
  let n = N(t, 1, 1, 12);
  return n ? e.inPhrase(e.everyXMonths(n)) : e.inPhrase(A(t.map((s) => e.monthNames[s - 1]), e));
}
function fe(r3, e) {
  if (r3.starYear) return "";
  let t = w(r3.year, 0, 1);
  if (t.length === 9999) return "";
  let n = N(t, 0, 1, 9999);
  return n ? e.inPhrase(e.everyXYears(n)) : e.inPhrase(e.yearPhrase(C(t, e)));
}
function Q(r3, e, t = $) {
  let n = [ue(r3, t), le(r3, e, t), de(r3, t), fe(r3, t)].filter((s) => s).join(", ");
  return n ? n.charAt(0).toUpperCase() + n.slice(1) + "." : "";
}
var ee = 1440 * 60 * 1e3;
var te = 30 * 1e3;
var U = [];
var re = class {
  name;
  options;
  _states;
  fn;
  _startAtRoundingMs = 0;
  _lastIntervalRun;
  getTz() {
    return this.options.timezone ?? this.options.utcOffset;
  }
  get _startAt() {
    return this.options.startAt;
  }
  get _stopAt() {
    return this.options.stopAt;
  }
  _nextTarget(e, t) {
    let n = this._next(e, t);
    return n ? n.getDate(false) : null;
  }
  _previousTarget(e, t) {
    let n = this._previous(new Date(this._toMs(e ?? t)), { startAt: this._startAt, stopAt: this._stopAt });
    return n ? n.getDate(false) : null;
  }
  _patternDate(e) {
    return j(new c(new Date(e), this.getTz()), -(this.options.dayOffset ?? 0));
  }
  _onceRun() {
    let e = this._states.once, t = this.options.dayOffset ?? 0;
    if (!e || !t) return e;
    let n = j(e, t), s = n.tz;
    if (typeof s == "number") return new c(n.getDate(), s);
    let i = M(b(n.year, n.month + 1, n.day, n.hour, n.minute, n.second, s)), a = i.kind === "single" ? i.date : i.kind === "ambiguous" ? i.earlier : new Date(_(i.before.getTime(), i.after.getTime(), s));
    return new c(new Date(a.getTime() + n.ms), s);
  }
  _isBeforeStartAt(e, t) {
    return !!t && e < t.getTime() - this._startAtRoundingMs;
  }
  static validate(e, t) {
    try {
      let n = L(t);
      return e instanceof Date || typeof e == "string" && e.indexOf(":") > 0 ? new c(e, n.timezone ?? n.utcOffset) : new v(e, n.timezone, { mode: n.mode, alternativeWeekdays: n.alternativeWeekdays, sloppyRanges: n.sloppyRanges, fixedTimeRule: n.fixedTimeRule }), n.timezone && new c(/* @__PURE__ */ new Date(), n.timezone), { valid: true };
    } catch (n) {
      let { message: s, field: i, value: a } = n ?? {}, u = typeof s == "string" ? s : String(n);
      return i === void 0 ? { valid: false, message: u } : { valid: false, message: u, field: i, value: a };
    }
  }
  constructor(e, t, n) {
    let s, i;
    if (k(t)) i = t;
    else if (typeof t == "object") s = t;
    else if (t !== void 0) throw new Error("Cron: Invalid argument passed for optionsIn. Should be one of function, or object (options).");
    if (k(n)) i = n;
    else if (typeof n == "object") s = n;
    else if (n !== void 0) throw new Error("Cron: Invalid argument passed for funcIn. Should be one of function, or object (options).");
    this.name = s?.name;
    let a = s?.startAt;
    this.options = L(s), a && this._startAt && (this._startAtRoundingMs = this._startAt.getTime() - new c(a, this.getTz()).getTime());
    let u = !!e && (e instanceof Date || typeof e == "string" && e.indexOf(":") > 0);
    if (this._states = { kill: false, running: 0, previousRun: void 0, currentRun: void 0, once: void 0, currentTimeout: void 0, maxRuns: s ? this.options.maxRuns : void 0, paused: this.options.paused, pattern: u ? new v("* * * * *", void 0, { mode: "auto" }) : new v(e, this.options.timezone, { mode: this.options.mode, alternativeWeekdays: this.options.alternativeWeekdays, sloppyRanges: this.options.sloppyRanges, fixedTimeRule: this.options.fixedTimeRule }) }, u && (this._states.once = new c(e, this.getTz())), this.name) {
      if (U.find((h) => h.name === this.name)) throw new Error("Cron: Tried to initialize new named job '" + this.name + "', but name already taken.");
      U.push(this);
    }
    return i !== void 0 && K(i) && (this.fn = i, this.schedule()), this;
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
    return new H(this, e);
  }
  _enumerateRuns(e, t, n) {
    let s = [], i = /* @__PURE__ */ new Date(), a = t;
    for (; e-- > 0; ) {
      let u = n === "next" ? this._nextTarget(a, i) : this._previousTarget(a, i);
      if (!u) break;
      s.push(u), a = u;
    }
    return s;
  }
  match(e) {
    if (this._states.once) {
      let n = new c(e, this.getTz());
      n.ms = 0;
      let s = new c(this._states.once, this.getTz());
      return s.ms = 0, n.getTime() === s.getTime();
    }
    let t = new c(e, this.getTz());
    return t.ms = 0, t.match(this._states.pattern, this.options);
  }
  getPattern() {
    if (!this._states.once) return this._states.pattern ? this._states.pattern.pattern : void 0;
  }
  describe(e = $) {
    if (!(this._states.once || !this._states.pattern)) return Q(this._states.pattern, !!this.options.domAndDow, e);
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
    return this._states.running > 0;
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
  _clearTimeout() {
    this._states.currentTimeout !== void 0 && (clearTimeout(this._states.currentTimeout), this._states.currentTimeout = void 0);
  }
  stop() {
    this._states.kill = true, this._clearTimeout();
    let e = U.indexOf(this);
    e >= 0 && U.splice(e, 1);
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
  _schedule(e, t, n) {
    if (e && this.fn) throw new Error("Cron: It is not allowed to schedule two functions using the same Croner instance.");
    e && (this.fn = e), this._clearTimeout();
    let s = t ?? /* @__PURE__ */ new Date(), i = this._states.currentRun;
    i && i.getTime() > s.getTime() && (i = void 0);
    let a = this._nextTarget(i, s);
    a && a <= s && n && n > s && (a = n);
    let u = a && !this._startAt && a.getTime() > s.getTime() ? a : this._nextTarget(void 0, s);
    if (a === null || u === null || isNaN(u.getTime())) return this.fn !== void 0 && this.stop(), this;
    let o = u.getTime() - s.getTime();
    o > te && (o = te), o < 0 && (o = this._states.paused ? 1e3 : 0);
    let h = a > u ? a : u;
    return this._states.currentTimeout = setTimeout(() => this._checkTrigger(h), o), this._states.currentTimeout && this.options.unref && G(this._states.currentTimeout), this;
  }
  async _trigger(e = /* @__PURE__ */ new Date()) {
    this._states.running++, this._states.currentRun = new c(e, this.getTz());
    try {
      if (this.options.catch) try {
        this.fn !== void 0 && await this.fn(this, this.options.context);
      } catch (t) {
        if (k(this.options.catch)) try {
          Promise.resolve(this.options.catch(t, this)).catch(() => {
          });
        } catch {
        }
      }
      else this.fn !== void 0 && await this.fn(this, this.options.context);
    } finally {
      this._states.previousRun = new c(e, this.getTz()), this._states.running--;
    }
  }
  async trigger() {
    await this._trigger();
  }
  runsLeft() {
    return this._states.maxRuns;
  }
  _checkTrigger(e) {
    if (this._states.currentTimeout = void 0, this._states.kill) return;
    let t = /* @__PURE__ */ new Date(), n = !this._states.paused && t.getTime() >= e.getTime(), s = this._states.running > 0 && this.options.protect;
    n && !s ? (this._states.maxRuns !== void 0 && this._states.maxRuns--, this._trigger(t)) : n && s && k(this.options.protect) && setTimeout(() => this.options.protect(this), 0), this._schedule(void 0, n ? void 0 : t, e);
  }
  _next(e, t, n) {
    let s = n ? n.startAt : this._startAt, i = n ? n.stopAt : this._stopAt, a = !!e, u = !!(e || this._states.currentRun);
    !e && s && this.options.interval && (e = this._calculatePreviousRun(s, t), u = !!e);
    let o = this._toMs(e ?? t ?? /* @__PURE__ */ new Date());
    s && o < s.getTime() && (o = s.getTime() - 1e3, u = false);
    let h = this._onceRun(), l = h ?? this._findOccurrence(o, 1, u);
    if (h) {
      let d = h.getTime(), y = o - d;
      if (this._isBeforeStartAt(d, s) || this._states.currentRun && d <= this._states.currentRun.getTime() || (a ? y >= 0 : y > 1e3 && !this.options.allowPast)) return null;
    }
    return l === null || this._states.maxRuns !== void 0 && this._states.maxRuns <= 0 || this._states.kill || i && l.getTime() >= i.getTime() ? null : l;
  }
  _previous(e, t) {
    let n = this._toMs(e ?? /* @__PURE__ */ new Date());
    t.stopAt && n > t.stopAt.getTime() && (n = t.stopAt.getTime());
    let s = this._onceRun();
    if (s) {
      let a = s.getTime();
      return !this._isBeforeStartAt(a, t.startAt) && a < n ? s : null;
    }
    let i = this._findOccurrence(n, -1);
    return i === null || t.startAt && i.getTime() < t.startAt.getTime() ? null : i;
  }
  _toMs(e) {
    if (e instanceof Date) return e.getTime();
    let t = new c(e, this.getTz());
    return t.getTime() + (typeof t.tz == "string" ? t.ms : 0);
  }
  _findOccurrence(e, t, n = false) {
    let s = this.options.interval ?? 0;
    if (s > 1 && (t === -1 || n)) {
      e += (s - 1) * 1e3 * t;
      let l = new Date(e);
      if (isNaN(l.getTime())) return null;
      let d = new c(l, this.getTz()).year;
      if (!(d >= 1 && d <= 9999)) return null;
      n = false;
    }
    let i = this._walk(this._patternDate(e), e, t, n), a = this.getTz();
    if (this._states.pattern.isFixedTime && t === 1 || typeof a == "number" || Z(e, a) !== (t === 1 ? "earlier" : "later")) return i;
    let u = Math.floor(e / 1e3) * 1e3, o = t === 1 ? _(u, u + ee, a) : _(u - ee, u, a) - 1e3;
    if (i && (o - i.getTime()) * t > 0) return i;
    let h = this._walk(this._patternDate(o), o - t, t, false, true);
    return !i || !h ? i ?? h : (i.getTime() - h.getTime()) * t > 0 ? h : i;
  }
  _walk(e, t, n, s, i = false) {
    let a = this._states.pattern, u = (l, d) => n === 1 ? l.increment(a, this.options, d) : l.decrement(a, this.options, d), o = new c(e, this.getTz());
    (!i || !o.match(a, this.options)) && (o = u(o, s));
    let h = e.year;
    for (; o; ) {
      if (n === 1 && a.starYear && o.year - h > 400) return null;
      let l = this._runAt(o, t, n);
      if (l) return new c(l, this.getTz());
      o = u(o, false);
    }
    return null;
  }
  _runAt(e, t, n) {
    let s = (m) => (m.getTime() - t) * n > 0, i = j(e, this.options.dayOffset ?? 0), a = i.tz;
    if (typeof a == "number") {
      let m = i.getDate();
      return s(m) ? m : null;
    }
    let u = b(i.year, i.month + 1, i.day, i.hour, i.minute, i.second, a), o = M(u), h = this._states.pattern.isFixedTime;
    if (o.kind === "single") return s(o.date) ? o.date : null;
    if (o.kind === "ambiguous") {
      let { earlier: m, later: D } = o;
      return (h ? [m] : n === 1 ? [m, D] : [D, m]).find(s) ?? null;
    }
    if (!h) return null;
    let l = new Date(_(o.before.getTime(), o.after.getTime(), a)), d = p(l, a);
    return d.y === u.y && d.m === u.m && d.d === u.d && s(l) ? l : null;
  }
  _calculatePreviousRun(e, t) {
    let n = new c(t, this.getTz()).getTime();
    if (e.getTime() > n) return;
    let s = this._lastIntervalRun, i;
    if (s && s.startAtMs === e.getTime() && s.run.getTime() <= n) i = s.run;
    else if (i = this._findOccurrence(e.getTime() - 1e3, 1), i === null || i.getTime() > n) return;
    let a = this.options.interval * 1e3;
    for (; i.getTime() + a <= n; ) {
      let u = this._findOccurrence(i.getTime(), 1, true);
      if (u === null || u.getTime() > n) break;
      i = u;
    }
    return this._lastIntervalRun = { startAtMs: e.getTime(), run: i }, i;
  }
};
function j(r3, e) {
  let t = new c(r3, r3.tz);
  if (e === 0) return t;
  let n = new Date(g(r3.year, r3.month, r3.day + e));
  return t.year = n.getUTCFullYear(), t.month = n.getUTCMonth(), t.day = n.getUTCDate(), t;
}
var H = class {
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
  re as Cron
};
