export const consoleFormatting = {
  test() {
    for (const method of ["log", "error"]) {
      console[method]({
        get [Symbol.toStringTag]() {
          throw Object.create(null);
        },
      });
    }
  },
};

export const shortLivedWrappers = {
  test() {
    // Headers is a native JSG wrapper. Allocation alone must trigger reclamation
    // before the native pointer table fills, without retaining objects or forcing GC.
    let present;
    for (let i = 0; i < 40_000_000; i++) present = new Headers().has("x");
    if (present !== false) throw new Error("unexpected header in empty Headers");
  },
};
