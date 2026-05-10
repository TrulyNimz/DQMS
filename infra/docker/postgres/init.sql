-- DQMS PostgreSQL Initialization
-- Creates extensions and databases for all services

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pgcrypto";
CREATE EXTENSION IF NOT EXISTS "timescaledb";

-- Row-Level Security will be enabled per-table in service migrations
-- All tenant isolation enforced via tenant_id column + RLS policies

-- Shared enum types
DO $$ BEGIN
  CREATE TYPE token_channel AS ENUM ('KIOSK', 'WEB', 'MOBILE', 'WHATSAPP', 'SMS');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
  CREATE TYPE token_status AS ENUM ('WAITING', 'CALLED', 'SERVING', 'SERVED', 'NO_SHOW', 'CANCELLED');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
  CREATE TYPE vertical_type AS ENUM ('HOSPITAL', 'AIRPORT', 'BANK');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
  CREATE TYPE user_role AS ENUM (
    'SUPER_ADMIN', 'TENANT_ADMIN', 'BRANCH_MANAGER',
    'SUPERVISOR', 'AGENT', 'KIOSK', 'DISPLAY', 'CUSTOMER'
  );
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
  CREATE TYPE device_status AS ENUM ('REGISTERED', 'ONLINE', 'IDLE', 'PRINTING', 'OFFLINE', 'MAINTENANCE');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
  CREATE TYPE appointment_status AS ENUM ('BOOKED', 'CONFIRMED', 'CHECKED_IN', 'COMPLETED', 'CANCELLED', 'NO_SHOW');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;
