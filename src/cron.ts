type CronField = {
  matches(value: number): boolean;
};

function parseCronNumber(value: string, min: number, max: number, field: string): number {
  if (!/^\d+$/.test(value)) {
    throw new Error(`Invalid ${field} cron value: ${value}`);
  }
  const parsed = Number(value);
  if (parsed < min || parsed > max) {
    throw new Error(`Out-of-range ${field} cron value: ${value}`);
  }
  return parsed;
}

function parseCronField(expression: string, min: number, max: number, field: string): CronField {
  const accepted = new Set<number>();
  const parts = expression.split(",");
  if (parts.length === 0) {
    throw new Error(`Invalid ${field} cron field.`);
  }

  for (const part of parts) {
    const [base = "", stepText, ...extraSteps] = part.split("/");
    if (extraSteps.length > 0) {
      throw new Error(`Invalid ${field} cron field: ${part}`);
    }
    const step =
      stepText === undefined ? 1 : parseCronNumber(stepText, 1, max - min + 1, `${field} step`);
    let start = min;
    let end = max;

    if (base !== "*") {
      const range = base.split("-");
      if (range.length === 1) {
        start = parseCronNumber(range[0] ?? "", min, max, field);
        end = stepText === undefined ? start : max;
      } else if (range.length === 2) {
        start = parseCronNumber(range[0] ?? "", min, max, field);
        end = parseCronNumber(range[1] ?? "", min, max, field);
        if (start > end) {
          throw new Error(`Invalid ${field} cron range: ${base}`);
        }
      } else {
        throw new Error(`Invalid ${field} cron field: ${part}`);
      }
    }

    for (let value = start; value <= end; value += step) {
      accepted.add(value);
    }
  }

  return { matches: (value) => accepted.has(value) };
}

type CronSchedule = {
  minute: CronField;
  hour: CronField;
  day: CronField;
  month: CronField;
  weekday: CronField;
  anyDay: boolean;
  anyWeekday: boolean;
};

/** Parses all five fields, so an invalid one is reported whatever the others match. */
function parseCron(expression: string): CronSchedule {
  const fields = expression.trim().split(/\s+/);
  if (fields.length !== 5) {
    throw new Error("Cron expressions must have five fields: minute hour day month weekday.");
  }
  const [minute, hour, day, month, weekday] = fields;
  if (!minute || !hour || !day || !month || !weekday) {
    throw new Error("Invalid cron expression.");
  }
  return {
    minute: parseCronField(minute, 0, 59, "minute"),
    hour: parseCronField(hour, 0, 23, "hour"),
    day: parseCronField(day, 1, 31, "day"),
    month: parseCronField(month, 1, 12, "month"),
    weekday: parseCronField(weekday, 0, 7, "weekday"),
    anyDay: day === "*",
    anyWeekday: weekday === "*",
  };
}

export function matchesCron(expression: string, date: Date): boolean {
  const schedule = parseCron(expression);
  const weekdayValue = date.getUTCDay();
  const dayMatches = schedule.day.matches(date.getUTCDate());
  const weekdayMatches =
    schedule.weekday.matches(weekdayValue) || (weekdayValue === 0 && schedule.weekday.matches(7));
  let calendarDayMatches = dayMatches || weekdayMatches;
  if (schedule.anyDay) {
    calendarDayMatches = schedule.anyWeekday || weekdayMatches;
  } else if (schedule.anyWeekday) {
    calendarDayMatches = dayMatches;
  }

  return (
    schedule.minute.matches(date.getUTCMinutes()) &&
    schedule.hour.matches(date.getUTCHours()) &&
    schedule.month.matches(date.getUTCMonth() + 1) &&
    calendarDayMatches
  );
}

/** Throws when any of the five fields is malformed or out of range. */
export function assertValidCron(expression: string): void {
  parseCron(expression);
}
