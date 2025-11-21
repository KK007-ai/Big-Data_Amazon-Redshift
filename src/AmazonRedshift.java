/*
 * File: AmazonRedshift.java
 * Author: Kaushal Kushwaha (G24AI2098)
 */

import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.sql.*;

public class AmazonRedshift {

    // -------------------------------------------
    // Database connection handle used throughout
    // -------------------------------------------
    private Connection con;

    // TODO: update with your cluster details (DO NOT commit real credentials)
    // The following are intentionally preserved from your original file.
    private static final String URL = "jdbc:redshift://default-workgroup.643842899159.us-east-1.redshift-serverless.amazonaws.com:5439/dev";
    private static final String USER = "admin";
    private static final String PASSWORD = "ZBQWBccfnn766%!";

    // Folders used for DDL/data files
    private static final String DDL_FOLDER = "ddl";
    private static final String DATA_FOLDER = "data";

    /**
     * Main: connects, runs queries, prints results and closes resources.
     * This mirrors the simple execution flow used in the original assignment.
     */
    public static void main(String[] args) {
        AmazonRedshift q = new AmazonRedshift();
        ResultSet rs1 = null;
        ResultSet rs2 = null;
        ResultSet rs3 = null;

        try {
            // 1) connect() — make a connection to the database. [5]
            q.connect();

            // Optional: use drop/create/insert when you want to rebuild data locally
            // q.drop();
            // q.create();
            // q.insert();

            // 6) query1() — most recent top 10 orders in America
            rs1 = q.query1();
            System.out.println(q.resultSetToString(rs1, 20));

            // 7) query2() — customer key & total spent for urgent orders (largest segment, outside Europe)
            rs2 = q.query2();
            System.out.println(q.resultSetToString(rs2, 20));

            // 8) query3() — count of line items ordered in 6-year window from 1997-04-01 grouped by priority
            rs3 = q.query3();
            System.out.println(q.resultSetToString(rs3, 20));
        } catch (Exception e) {
            // Print stack trace for debugging if anything goes wrong
            e.printStackTrace();
        } finally {
            // Close ResultSets if open
            try { if (rs1 != null) rs1.close(); } catch (SQLException ignored) {}
            try { if (rs2 != null) rs2.close(); } catch (SQLException ignored) {}
            try { if (rs3 != null) rs3.close(); } catch (SQLException ignored) {}
            // 2) close() — close the connection to the database. [5]
            q.close();
        }
    }

    /* =========================================================================
     * 1) connect() — Make a connection to the database. [5 marks]
     *
     * Human comment: This method tries to load the Redshift JDBC driver
     * (helps in environments where automatic driver loading isn't reliable),
     * then it opens a JDBC connection using the URL/USER/PASSWORD constants above.
     * ========================================================================= */
    public Connection connect() throws SQLException {
        System.out.println("Connecting to Redshift at: " + URL);
        try {
            // Try the common Redshift driver class first; fallback to older classname if needed.
            Class.forName("com.amazon.redshift.jdbc.Driver");
        } catch (ClassNotFoundException e) {
            // If the class isn't found you'll get a helpful SQLException below.
            throw new SQLException("Redshift JDBC driver not found in classpath.", e);
        }

        // Establish the connection (kept exactly as in original)
        con = DriverManager.getConnection(URL, USER, PASSWORD);
        System.out.println("Connected!");
        return con;
    }

    /* =========================================================================
     * 3) drop() — Drop all the tables from the database. Note: schema name will be dev. [5 marks]
     *
     * Drops tables in a deterministic order to avoid FK/dep problems.
     * It first attempts to drop the table qualified with schema `dev`, otherwise
     * it tries the unqualified table name as a fallback (helps in odd schema setups).
     * ========================================================================= */
    public void drop() {
        System.out.println("Dropping all the tables...");

        String[] tables = {
                "lineitem", "orders", "customer", "nation",
                "region", "supplier", "part", "partsupp"
        };

        Statement stmt = null;
        try {
            stmt = con.createStatement();
            for (String t : tables) {
                String sql = "DROP TABLE IF EXISTS dev." + t + " CASCADE;";
                try {
                    // Preferred: drop table in dev schema
                    stmt.execute(sql);
                    System.out.println("Dropped dev." + t);
                } catch (SQLException inner) {
                    // Fallback: try unqualified table name if schema-qualified drop fails
                    try {
                        stmt.execute("DROP TABLE IF EXISTS " + t + " CASCADE;");
                        System.out.println("Dropped " + t + " (unqualified).");
                    } catch (SQLException e2) {
                        // If both tries fail, print a helpful message and continue with other tables
                        System.err.println("Could not drop " + t + ": " + e2.getMessage());
                    }
                }
            }
        } catch (SQLException e) {
            System.err.println("Error in drop(): " + e.getMessage());
        } finally {
            if (stmt != null) try { stmt.close(); } catch (SQLException ignored) {}
        }
    }

    /* =========================================================================
     * 4) create() — Create the database dev and the tables. [5 marks]
     *
     * Reads SQL files from the ddl/ folder (expected to contain
     * CREATE TABLE statements). We execute each semicolon-separated statement
     * and commit after running all DDL to ensure visibility for subsequent steps.
     * ========================================================================= */
    public void create() throws SQLException {
        System.out.println("Creating tables from DDL files in folder: " + DDL_FOLDER);

        File ddlDir = new File(DDL_FOLDER);
        if (!ddlDir.exists() || !ddlDir.isDirectory()) {
            System.err.println("DDL folder missing: " + DDL_FOLDER + " (please add your .sql files).");
            return;
        }

        File[] files = ddlDir.listFiles((d, name) -> name.toLowerCase().endsWith(".sql"));
        if (files == null || files.length == 0) {
            System.err.println("No .sql files found in " + DDL_FOLDER);
            return;
        }

        java.util.Arrays.sort(files); // deterministic order

        boolean origAuto = con.getAutoCommit();
        con.setAutoCommit(false); // better to run DDL in a transaction and commit once

        try (Statement st = con.createStatement()) {
            for (File f : files) {
                System.out.println("Executing DDL file: " + f.getName());
                String content = new String(java.nio.file.Files.readAllBytes(f.toPath()), StandardCharsets.UTF_8);
                String[] parts = content.split(";");
                for (String p : parts) {
                    String sql = p.trim();
                    if (sql.isEmpty()) continue;
                    try {
                        st.execute(sql);
                    } catch (SQLException e) {
                        // Log and continue — many DDL dumps contain statements that may not be needed
                        System.err.println("DDL execution error in " + f.getName() + ": " + e.getMessage());
                        System.err.println("Statement preview: " + (sql.length() > 200 ? sql.substring(0,200) + "..." : sql));
                    }
                }
            }
            con.commit();
            System.out.println("create() completed and committed.");
        } catch (Exception e) {
            System.err.println("Error during create(): " + e.getMessage());
            try { con.rollback(); } catch (Exception ignore) {}
        } finally {
            con.setAutoCommit(origAuto);
        }
    }

    /* =========================================================================
     * 5) insert() — Add the standard TPC-H data into the database from files in `data/`. [10 marks]
     *
     * This method scans the data/ folder for .sql files (INSERT or COPY
     * statements). It reads each file as a string, splits on semicolons, and executes
     * statements sequentially. Commits after each file to make sure next files can rely
     * on earlier inserts. For large volumes prefer S3 + COPY (faster).
     * ========================================================================= */
    public void insert() {
        System.out.println("Loading TPC-H Data from folder: " + DATA_FOLDER);
        String dataFolder = DATA_FOLDER;
        File folder = new File(dataFolder);

        if (!folder.exists() || !folder.isDirectory()) {
            System.err.println("Data folder not found: " + dataFolder +
                    ". If you are using S3 COPY create .sql files containing COPY statements here, or place INSERT scripts.");
            return;
        }

        // Get all .sql files from the folder
        File[] files = folder.listFiles((dir, name) -> name.toLowerCase().endsWith(".sql"));
        if (files == null || files.length == 0) {
            System.err.println("No .sql data files found in folder: " + dataFolder);
            return;
        }

        // Execute files in sorted order for determinism (region -> nation -> part -> ...)
        java.util.Arrays.sort(files);

        for (File f : files) {
            System.out.println("Executing data load file: " + f.getName());
            executeSqlFile(f);
        }

        System.out.println("Data loading complete (see log for per-file details).");
    }

    /**
     * Helper: read a SQL file fully and execute semicolon-separated statements.
     * The original behavior/logic is preserved — only comments and logging were added.
     */
    private void executeSqlFile(File file) {
        Statement stmt = null;

        try (BufferedReader br = new BufferedReader(
                new InputStreamReader(new FileInputStream(file), StandardCharsets.UTF_8))) {

            StringBuilder sb = new StringBuilder();
            String line;
            while ((line = br.readLine()) != null) {
                // Skip SQL single-line comments starting with '--'
                if (line.trim().startsWith("--")) continue;
                sb.append(line).append("\n");
            }

            String all = sb.toString();
            // Naive split on semicolon — matches the assignment hint
            String[] parts = all.split(";");

            stmt = con.createStatement();
            for (String p : parts) {
                String sql = p.trim();
                if (sql.isEmpty()) continue;
                try {
                    stmt.execute(sql);
                } catch (SQLException e) {
                    // Preserve original behavior: print error but continue executing the rest
                    System.err.println("Error executing statement (may be non-fatal): " + e.getMessage());
                    System.err.println("Statement preview: " + (sql.length() > 200 ? sql.substring(0,200) + "..." : sql));
                }
            }
        } catch (Exception e) {
            System.err.println("Error reading/executing file " + file.getName() + ": " + e.getMessage());
        } finally {
            if (stmt != null) try { stmt.close(); } catch (SQLException ignored) {}
        }
    }

    /* =========================================================================
     * 2) close() — Close the connection to the database. [5 marks]
     *
     * Gracefully closes the JDBC connection. If something goes wrong,
     * log an error message rather than crashing.
     * ========================================================================= */
    public void close() {
        System.out.println("Closing database connection.");
        if (con != null) {
            try {
                con.close();
                System.out.println("Connection closed.");
            } catch (SQLException e) {
                System.err.println("Error while closing connection: " + e.getMessage());
            }
        }
    }

    /* =========================================================================
     * 6) query1() — Returns the most recent top 10 orders with the total sale and
     * the date of the order for customers in America. [5 marks]
     *
     * Aggregates lineitem amounts per order (after discount) and
     * returns the 10 most recent orders for customers whose region is 'AMERICA'.
     * ========================================================================= */
    public ResultSet query1() throws SQLException {
        System.out.println("------------------ QUERY 1 ------------------");
        String sql = """
                SELECT o.o_orderkey,
                       SUM(l.l_extendedprice * (1 - l.l_discount)) AS total_sale,
                       o.o_orderdate
                FROM dev.public.orders o
                JOIN dev.public.lineitem l ON o.o_orderkey = l.l_orderkey
                JOIN dev.public.customer c ON o.o_custkey = c.c_custkey
                JOIN dev.public.nation n ON c.c_nationkey = n.n_nationkey
                JOIN dev.public.region r ON n.n_regionkey = r.r_regionkey
                WHERE r.r_name = 'AMERICA'
                GROUP BY o.o_orderkey, o.o_orderdate
                ORDER BY o.o_orderdate DESC
                LIMIT 10;
                """;
        // Return a ResultSet so caller can format/print as needed
        return con.prepareStatement(sql).executeQuery();
    }

    /* =========================================================================
     * 7) query2() — Returns the customer key and the total price a customer spent
     * in descending order, for all urgent orders that are not failed for all
     * customers who are outside Europe and belong to the largest market segment.
     * (Largest market segment = segment with most customers.) [10 marks]
     *
     * First find the largest market segment, then compute totals
     * for urgent, non-failed orders by customers in that segment and outside Europe.
     * ========================================================================= */
    public ResultSet query2() throws SQLException {
        System.out.println("------------------ QUERY 2 ------------------");

        // Step 1: find largest market segment (by customer count)
        String segSQL = """
                SELECT c_mktsegment
                FROM dev.public.customer
                GROUP BY c_mktsegment
                ORDER BY COUNT(*) DESC
                LIMIT 1;
                """;

        String largestSegment;
        try (Statement st = con.createStatement();
             ResultSet rs = st.executeQuery(segSQL)) {

            if (!rs.next()) {
                throw new SQLException("No market segments found in customer table.");
            }
            largestSegment = rs.getString(1);
        }

        // Step 2: compute total spending per customer with filters applied
        String sql = """
                SELECT c.c_custkey,
                       SUM(l.l_extendedprice * (1 - l.l_discount)) AS total_spent
                FROM dev.public.customer c
                JOIN dev.public.orders o ON c.c_custkey = o.o_custkey
                JOIN dev.public.lineitem l ON o.o_orderkey = l.l_orderkey
                JOIN dev.public.nation n ON c.c_nationkey = n.n_nationkey
                JOIN dev.public.region r ON n.n_regionkey = r.r_regionkey
                WHERE r.r_name <> 'EUROPE'
                  AND c.c_mktsegment = ?
                  AND o.o_orderpriority LIKE '%URGENT%'
                  AND o.o_orderstatus <> 'F'
                GROUP BY c.c_custkey
                ORDER BY total_spent DESC;
                """;

        PreparedStatement pst = con.prepareStatement(sql);
        pst.setString(1, largestSegment);
        return pst.executeQuery();
    }

    /* =========================================================================
     * 8) query3() — Returns a count of all the line items that were ordered
     * within the six years starting on April 1st, 1997 grouped by order priority.
     * Sort by order priority ascending. [10 marks]
     *
     * Uses the [1997-04-01, 2003-04-01) window as required by the spec.
     * ========================================================================= */
    public ResultSet query3() throws SQLException {
        System.out.println("------------------ QUERY 3 ------------------");
        String sql = """
                SELECT o.o_orderpriority,
                       COUNT(*) AS lineitem_count
                FROM dev.public.orders o
                JOIN dev.public.lineitem l ON o.o_orderkey = l.l_orderkey
                WHERE o.o_orderdate >= DATE '1997-04-01'
                  AND o.o_orderdate < DATE '2003-04-01'
                GROUP BY o.o_orderpriority
                ORDER BY o.o_orderpriority ASC;
                """;
        return con.prepareStatement(sql).executeQuery();
    }

    /* =========================================================================
     * Helper: Convert a ResultSet to a human-readable String.
     * (This function is unchanged in logic — only comments added.)
     * ========================================================================= */
    public String resultSetToString(ResultSet rs, int maxrows) throws SQLException {
        StringBuilder out = new StringBuilder();
        ResultSetMetaData meta = rs.getMetaData();

        // column headers
        for (int i = 1; i <= meta.getColumnCount(); i++) {
            out.append(meta.getColumnName(i));
            if (i < meta.getColumnCount()) out.append(" | ");
        }
        out.append("\n");

        int count = 0;
        while (rs.next()) {
            if (count < maxrows) {
                for (int i = 1; i <= meta.getColumnCount(); i++) {
                    out.append(rs.getObject(i));
                    if (i < meta.getColumnCount()) out.append(" | ");
                }
                out.append("\n");
            }
            count++;
        }
        out.append("Rows returned: ").append(count).append("\n");
        return out.toString();
    }
}
