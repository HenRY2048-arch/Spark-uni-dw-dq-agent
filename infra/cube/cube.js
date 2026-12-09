const { DuckDBDriver } = require('@cubejs-backend/duckdb-driver');

const s3Endpoint = (process.env.CUBEJS_DB_DUCKDB_S3_ENDPOINT || 'seaweedfs:8333')
  .replace(/^https?:\/\//, '');

module.exports = {
  schemaPath: 'model',
  telemetry: false,
  contextToGroups: ({ securityContext }) => securityContext.groups || [],
  driverFactory: () =>
    new DuckDBDriver({
      initSql: `CREATE OR REPLACE SECRET crt_s3 (
        TYPE S3,
        KEY_ID '${process.env.CUBEJS_DB_DUCKDB_S3_ACCESS_KEY_ID}',
        SECRET '${process.env.CUBEJS_DB_DUCKDB_S3_SECRET_ACCESS_KEY}',
        REGION '${process.env.CUBEJS_DB_DUCKDB_S3_REGION}',
        ENDPOINT '${s3Endpoint}',
        URL_STYLE 'path',
        USE_SSL false
      )`,
    }),
};
