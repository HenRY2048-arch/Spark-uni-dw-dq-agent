const { DuckDBInstance } = require('@duckdb/node-api');

(async () => {
  const instance = await DuckDBInstance.create(':memory:');
  const connection = await instance.connect();
  try {
    for (const extension of ['httpfs', 'delta']) {
      await connection.run(`INSTALL ${extension}`);
      await connection.run(`LOAD ${extension}`);
    }
  } finally {
    connection.closeSync();
    instance.closeSync();
  }
})().catch((error) => {
  console.error(error);
  process.exit(1);
});
