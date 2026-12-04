import express from "express";
import { requireAuth } from "../../modules/util/auth.js";
import { apiDB } from "../../modules/util/resourceManagers/db.js";
import Cursor from "pg-cursor";
import { parseBoolParam } from "../../modules/util/util.js";
import moment from "moment-timezone";


export const router = express.Router();

const MAX_QUERY = 1000000;
const PERIOD_MAP = {
  hourly: ["api_logs_hourly", "hour_bucket"],
  daily: ["api_logs_daily", "day_bucket"],
  monthly: ["api_logs_monthly", "month_bucket"],
  yearly: ["api_logs_yearly", "year_bucket"]
} as const;


router.get("/logs/stats/:period(hourly|daily|monthly|yearly)", requireAuth("userdata"), async (req, res) => {
  const { period } = req.params;
  let {
    reverse = false,
    utc = false,
    start_date,
    end_date,
    limit = 10000,
    offset
  }: any = req.query;

  const [ logTable, bucketName ] = PERIOD_MAP[period];

  const e400 = (msg: string) => {
    res.status(400)
    .send(msg);
  }

  utc = parseBoolParam(utc);
  reverse = parseBoolParam(reverse);

  let params: string[] = [];
  let whereClauses = [];

  if(start_date) {
    let date = new Date(start_date);
    // ensure valid date produced by input
    if(isNaN(date.getTime())) {
      return e400("Invalid start date format. Dates must be ISO 8601 compliant.");
    }
    params.push(date.toISOString());
    whereClauses.push(`${bucketName} >= $${params.length}`);
  }

  if(end_date) {
    let date = new Date(end_date);
    // ensure valid date produced by input
    if(isNaN(date.getTime())) {
      return e400("Invalid end date format. Dates must be ISO 8601 compliant.");
    }
    params.push(date.toISOString());
    whereClauses.push(`${bucketName} <= $${params.length}`);
  }


  let parsedLimit = parseInt(limit, 10);
  // default to max
  if(isNaN(parsedLimit)) {
    return e400("Invalid limit parameter. Limit must be an integer.");
  }
  else if(parsedLimit < 1 || parsedLimit > MAX_QUERY) {
    limit = MAX_QUERY;
  }
  else {
    limit = parsedLimit;
  }

  let parsedOffset: number | undefined;
  if(offset !== undefined) {
    parsedOffset = parseInt(offset, 10);
    if(isNaN(parsedOffset) || parsedOffset < 0) {
      return e400("Invalid offset parameter. Offset must be a non-negative integer.");
    }
    offset = parsedOffset;
  }

  let whereClause = "";
  if(whereClauses.length > 0) {
    whereClause = `WHERE ${whereClauses.join(" AND ")}`;
  }

  let limitOffsetClause = "";
  params.push(limit.toString());
  limitOffsetClause += `LIMIT $${params.length}`;
  if(offset) {
    params.push(offset.toString());
    limitOffsetClause += ` OFFSET $${params.length}`;
  }

  
  let query = `
    SELECT
      ${bucketName} AS timestamp,
      total_requests AS requests,
      total_bytes AS bytes,
      total_files AS files,
      COALESCE(distinct_count(user_ip_hll), 0)::BIGINT AS ips,
      COALESCE(distinct_count(token_user_hll), 0)::BIGINT AS "tokenUsers"
    FROM ${logTable}
    ${whereClause}
    ORDER BY timestamp ${reverse ? "" : "DESC"}
    ${limitOffsetClause};
  `;

  const timezone = utc ? "UTC" : "Pacific/Honolulu";
  let data = await apiDB.query(query, params, async (cursor: Cursor) => {
    const rows = await cursor.read(limit);
    return rows.map((row: any) => {
      return {
        timestamp: moment(row.timestamp).tz(timezone).format(),
        requests: Number(row.requests),
        bytes: Number(row.bytes),
        files: Number(row.files),
        ips: Number(row.ips),
        tokenUsers: Number(row.tokenUsers)
      }
    });
  });

  return res.status(200)
  .json(data);
});








router.get("/logs/stats/all", requireAuth("userdata"), async (req, res) => {
  const query = `
    SELECT
      total_requests AS requests,
      total_bytes AS bytes,
      total_files AS files,
      unique_user_ips AS ips,
      unique_token_users AS "tokenUsers"
    FROM api_logs_all_time;
  `;

  let data = await apiDB.query(query, [], async (cursor: Cursor) => {
    let rows =  await cursor.read(1);
    let data = {
      requests: Number(rows[0].requests),
      bytes: Number(rows[0].bytes),
      files: Number(rows[0].files),
      ips: Number(rows[0].ips),
      tokenUsers: Number(rows[0].tokenUsers)
    };
    return data;
  });
  
  return res.status(200)
  .json(data);
});







router.get("/logs/emails", requireAuth("userdata"), async (req, res) => {
  let {
    reverse = false,
    utc = false,
    focus = "last_seen",
    start_date,
    end_date,
    limit = 10000,
    offset
  }: any = req.query;

  const e400 = (msg: string) => {
    res.status(400)
    .send(msg);
  }

  utc = parseBoolParam(utc);
  reverse = parseBoolParam(reverse);

  if(focus !== "first_seen") {
    focus = "last_seen";
  }

  let params: string[] = [];
  let whereClauses = [];

  if(start_date) {
    let date = new Date(start_date);
    // ensure valid date produced by input
    if(isNaN(date.getTime())) {
      return e400("Invalid start date format. Dates must be ISO 8601 compliant.");
    }
    params.push(date.toISOString());
    whereClauses.push(`${focus} >= $${params.length}`);
  }

  if(end_date) {
    let date = new Date(end_date);
    // ensure valid date produced by input
    if(isNaN(date.getTime())) {
      return e400("Invalid end date format. Dates must be ISO 8601 compliant.");
    }
    params.push(date.toISOString());
    whereClauses.push(`${focus} <= $${params.length}`);
  }


  let parsedLimit = parseInt(limit, 10);
  // default to max
  if(isNaN(parsedLimit)) {
    return e400("Invalid limit parameter. Limit must be an integer.");
  }
  else if(parsedLimit < 1 || parsedLimit > MAX_QUERY) {
    limit = MAX_QUERY;
  }
  else {
    limit = parsedLimit;
  }

  let parsedOffset: number | undefined;
  if(offset !== undefined) {
    parsedOffset = parseInt(offset, 10);
    if(isNaN(parsedOffset) || parsedOffset < 0) {
      return e400("Invalid offset parameter. Offset must be a non-negative integer.");
    }
    offset = parsedOffset;
  }

  let whereClause = "";
  if(whereClauses.length > 0) {
    whereClause = `WHERE ${whereClauses.join(" AND ")}`;
  }

  let limitOffsetClause = "";
  params.push(limit.toString());
  limitOffsetClause += `LIMIT $${params.length}`;
  if(offset) {
    params.push(offset.toString());
    limitOffsetClause += ` OFFSET $${params.length}`;
  }

  let query = `
    SELECT
      email,
      first_seen AS "firstSeen",
      last_seen as "lastSeen",
      request_count as "requestCount"
    FROM api_unique_emails
    ${whereClause}
    ORDER BY ${focus} ${reverse ? "" : "DESC"}
    ${limitOffsetClause};
  `;

  const timezone = utc ? "UTC" : "Pacific/Honolulu";
  let data = await apiDB.query(query, params, async (cursor: Cursor) => {
    const rows = await cursor.read(limit);
    return rows.map((row: any) => ({
      email: row.email,
      firstSeen: moment(row.firstSeen).tz(timezone).format(),
      lastSeen: moment(row.lastSeen).tz(timezone).format(),
      requestCount: Number(row.requestCount)
    }));
  });
  
  return res.status(200)
  .json(data);
});


router.get("/logs/emails/list", requireAuth("userdata"), async (req, res) => {
  let query = `
    SELECT email
    FROM api_unique_emails;
  `;

  let data = await apiDB.query(query, [], async (cursor: Cursor) => {
    return await cursor.read(100000);
  }, { rowMode: "array" });
  
  let emails = data.flat();
  return res.status(200)
  .json(emails);
});