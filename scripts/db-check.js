const pool = require("../src/db/pool");

async function checkDatabase() {
    try {
        const result = await pool.query("SELECT 1");

        console.log("Database connected successfully!");
        console.log(result.rows[0]);

    } catch (error) {
        console.error("Database connection failed:", error.message);

    } finally {
        await pool.end();
    }
}

checkDatabase();
