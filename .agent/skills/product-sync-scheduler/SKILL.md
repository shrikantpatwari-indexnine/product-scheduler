---
name: product-sync-scheduler
description: Automated setup for fetching public online products and scheduling upserts to MongoDB using Agenda every 10 minutes.
---

# Product Sync Scheduler Skill

## Core Mission
When activated, this skill provisions an automated Node.js microservice inside the sandbox that extracts data from a public products API, connects to a specified MongoDB instance, and installs an Agenda schedule executing precisely every 10 minutes.

## Implementation Workflow

### Step 1: Initialize Project Sandbox
The agent must verify or initialize a Node.js repository and inject the requisite task architecture dependencies:
* `agenda` (Job lifecycle engine)
* `mongoose` (Database abstraction layer)
* `axios` (HTTP client extraction tool)
* `dotenv` (Environment variable isolation)

### Step 2: Write Source Manifests
Generate three functional, self-healing system components exactly as configured:
1. `Product.js`: Core database model keeping native unique identity (`productId`).
2. `scheduler.js`: Agenda instance connection registry.
3. `index.js`: Runtime bulk-updating logic executing structural upserts.

### Step 3: Deployment Testing & Execution
1. Ensure `.env` is loaded safely using proxy policies where needed.
2. Trigger the daemon process using `node index.js`.
3. Check `agendaJobs` collections to guarantee structural task definitions match target intervals.
