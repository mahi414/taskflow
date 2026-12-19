
const { Pool } = require("pg");

const pool = new Pool({
    host: "localhost",
    port: 5432,
    user: "taskflow",
    password: "taskflow_dev_password",
    database: "taskflow",
    max: 10
});

module.exports = pool;
