import express from "express";
import { requireAuth } from "../../modules/util/auth.js";

export const router = express.Router();

router.get("/logs/:period(hourly|daily|monthly|yearly)", requireAuth("userdata"), async (req, res) => {

});