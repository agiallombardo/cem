// Cube Core configuration. Connection settings come from the environment only (see README.md):
// Cube reads its CUBEJS_DB_* variables itself. There is deliberately no default database type.
if (!process.env.CUBEJS_DB_TYPE) {
  throw new Error('CUBEJS_DB_TYPE must be set in the environment (there is no default)');
}

module.exports = {
  // No pre-aggregations are defined (summary.* already is the rollup), so no refresh worker.
  scheduledRefreshTimer: false,
  // Days and dates are UTC in the database; a client time zone would shift them into other days.
  queryRewrite: (query) => ({ ...query, timezone: 'UTC' }),
};
