const DAYS_IN_MONTH = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
const FORMATS = {
  email: /^[^\s@]+@[^\s@.]+(?:\.[^\s@.]+)+$/,
  uuid: /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i,
  'date-time':
    /^\d{4}-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01])T(?:[01]\d|2[0-3]):[0-5]\d:(?:[0-5]\d|60)(?:\.\d+)?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$/,
  date: /^\d{4}-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01])$/,
  // One class for all characters, so a long value needs no stack. BAD_PERCENT checks each %.
  uri: /^[a-z][a-z\d+.-]*:[\w.~:/?#[\]@!$&'()*+,;=%-]+$/i,
  ipv4: /^(?:(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)(?:\.(?!$)|$)){4}$/,
  // Only the characters and the length. isIpv6 checks the groups.
  ipv6: /^[\da-f:.]{2,45}$/i,
} as const
const BAD_PERCENT = /%(?![\da-f]{2})/i
export type Format = keyof typeof FORMATS

export function matchesFormat(format: Format, value: string): boolean {
  if (!FORMATS[format].test(value)) return false
  if (format === 'uri') return !BAD_PERCENT.test(value) && URL.canParse(value)
  if (format === 'ipv6') return isIpv6(value)
  if (format !== 'date' && format !== 'date-time') return true
  const day = Number(value.slice(8, 10))
  if (day > 28 && day > daysInMonth(value)) return false
  return format === 'date' || !value.startsWith('60', 17) || validLeapSecond(value)
}

function daysInMonth(value: string): number {
  const month = Number(value.slice(5, 7))
  if (month !== 2) return DAYS_IN_MONTH[month - 1]!
  const year = Number(value.slice(0, 4))
  return year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0) ? 29 : 28
}

function validLeapSecond(value: string): boolean {
  let utcMinutes = Number(value.slice(11, 13)) * 60 + Number(value.slice(14, 16))
  if (!value.endsWith('Z')) {
    const offset = Number(value.slice(-5, -3)) * 60 + Number(value.slice(-2))
    utcMinutes += value.at(-6) === '-' ? offset : -offset
  }
  // A leap second falls in the last minute of the UTC day.
  return (utcMinutes + 1) % 1440 === 0
}

function isIpv6(value: string): boolean {
  const halves = value.split('::')
  if (halves.length > 2) return false
  const groups = halves.flatMap((half) => (half ? half.split(':') : []))
  let count = groups.length
  // An IPv4 address may stand at the end, in the place of two groups.
  if (value.includes('.')) {
    const last = groups.pop() ?? ''
    if (!value.endsWith(last) || !FORMATS.ipv4.test(last)) return false
    count++
  }
  if (!groups.every((group) => /^[\da-f]{1,4}$/i.test(group))) return false
  return halves.length === 2 ? count < 8 : count === 8
}
