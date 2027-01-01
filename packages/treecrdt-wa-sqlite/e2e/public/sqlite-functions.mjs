export function app_title(title) {
  if (title === 'reject') throw new Error('Rejected title');
  return title === null ? null : title.toUpperCase();
}

export function app_echo(value) {
  return value;
}

export function app_rejected_promise() {
  return Promise.reject(new Error('Unexpected async result'));
}
