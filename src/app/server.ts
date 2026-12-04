import express from "express";
import "express-async-errors";
import compression from "compression";
import cors from "cors";
import timeout from "connect-timeout";
import { initAndLog, errorHandler } from "./modules/util/reqHandlers.js";
import { flushLogs } from "./modules/util/logging.js";
import { port } from "./modules/util/config.js";
import { router as r1 } from "./endpoints/admin/misc/notify.js";
import { router as r2 } from "./endpoints/mesonet/db/db.js";
import { router as r3 } from "./endpoints/higre/higre.js";
import { router as r4 } from "./endpoints/admin/tokens/tokens.js";
import { router as r5 } from "./endpoints/admin/misc/misc.js";
import { router as r6 } from "./endpoints/hcdp/data/files.js";
import { router as r7 } from "./endpoints/mesonet/raw/raw.js";
import { router as r8 } from "./endpoints/hcdp/packageGen/packageGen.js";
import { router as r9 } from "./endpoints/hcdp/datasets/dates.js";
import { router as r10 } from "./endpoints/util/health.js";
import { router as r11 } from "./endpoints/mesonet/db/climateReport.js";
import { router as r12 } from "./endpoints/hcdp/data/raster.js";
import { router as r13 } from "./endpoints/hcdp/data/stations.js";
import { router as r14 } from "./endpoints/admin/jetstream/jetstream.js";
import { router as r15 } from "./endpoints/hcdp/acquisition/acquisition.js";
import { router as r16 } from "./endpoints/logs/logs.js";

import { tapisV3Manager } from "./modules/util/resourceManagers/tapis.js";

//add timestamps to output
import consoleStamp from 'console-stamp';
consoleStamp(console);

const routers = [r1, r2, r3, r4, r5, r6, r7, r8, r9, r10, r11, r12, r13, r14, r15, r16];

//process.env["NODE_TLS_REJECT_UNAUTHORIZED"] = "0";
process.env["NODE_ENV"] = "production";

////////////////////////////////
//////////server setup//////////
////////////////////////////////

const app = express();

app.options('*', cors());
app.set("trust proxy", ["loopback", "linklocal", "uniquelocal", "128.171.215.23"]);

//compress all HTTP responses
app.use(compression());
//timeout 5 minutes
app.use(timeout("5m"));

app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST");
  res.setHeader("Access-Control-Allow-Headers", "Origin, X-Requested-With, Content-Type, Accept, Authorization, Range, Content-Range, Cache-Control");
  res.setHeader("Access-Control-Expose-Headers", "X-Request-Id");
  //pass to next layer
  next();
});

// const slowLimit = slowDown({
// 	windowMs: 60 * 1000, // 1 minute window
// 	delayAfter: 300, // Dalay after 300 requests.
//   delayMs: (hits) => 1000 * (hits - 300), // delay by 1 second * number of hits over 300
//   store: pgStoreSlowAll
// });

// app.use(slowLimit);

// const cutoffLimit = rateLimit({
// 	windowMs: 60 * 1000, // 1 minute window
// 	limit: 1000, // Limit each IP to 1000 requests per `window`.
// 	standardHeaders: "draft-8", // draft-6: `RateLimit-*` headers; draft-7 & draft-8: combined `RateLimit` header
// 	legacyHeaders: false, // Disable the `X-RateLimit-*` headers.
//   message: "Too many requests from this IP. Requests are limited to 100 per minute.",
//   store: pgStoreLimitAll
// });

app.use(initAndLog);

app.use("/mesonet/db/measurements/insert", express.json({ limit: '50mb' }));
app.use(express.json());


for(let router of routers) {
  app.use("/", router);
}

app.use(errorHandler);

const server = app.listen(port, () => {
  console.log("Server running on port " + port);
});




////////////////////////////////
////////////////////////////////

/////////////////////////////
///////signal handling///////
/////////////////////////////

const signals = {
  "SIGHUP": 1,
  "SIGINT": 2,
  "SIGTERM": 15
};

function shutdown(code) {
  //stops new connections and completes existing ones before closing
  server.close(async () => {
    console.log(`Server shutdown.`);
    // stop tapis manager
    tapisV3Manager.close();
    // flush logs to database
    await flushLogs();
    process.exit(code);
  });
}

for(let signal in signals) {
  let signalVal = signals[signal];
  process.on(signal, () => {
    console.log(`Received ${signal}, shutting down server...`);
    shutdown(128 + signalVal);
  });
}

