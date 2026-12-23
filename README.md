# Travel Go — Unified Multi-Modal Travel Booking Platform on AWS

**Travel Go** is a cloud-ready full-stack booking platform built with **Python (Flask)**, **Boto3**, **Amazon DynamoDB**, **Amazon SNS**, **AWS IAM Roles**, and **Amazon EC2**. It unifies **Flights, Trains, Buses, and Hotels** inside one responsive web application with instant booking alerts and a persistent **Local Demo Mode** for offline development.

---

## 1. Project Overview

Travel Go eliminates the friction of juggling separate portals for transportation and accommodation. Travellers can search all four modes from a single interface, select exact seats or hotel room categories, apply promo codes, print digital e-tickets, reschedule dates, cancel trips with automatic refund estimation, and receive real-time notifications on every booking lifecycle event.

## 2. Problem Statement

Travellers often have to use separate websites to book buses, trains, flights, and hotels, which makes planning slow and confusing, and they rarely get instant updates when a booking is confirmed or cancelled. Travel services also need a system that scales with demand and keeps user data secure. Travel Go solves this with a unified cloud booking platform on AWS using DynamoDB for scalable storage, SNS for real-time email alerts, IAM instance profiles for least-privilege access, and EC2 for hosting.

## 3. Key Features

- **Unified Multi-Modal Search:** Search and filter Flights, Trains, Buses, and Hotels by origin, destination, date, guests, fare ceiling, rating, keyword, and sort order.
- **Interactive Seat & Room Selection:** Live seat grid for flights, trains, and buses (prevents double-booking of confirmed seats) and tiered room category picker for hotels.
- **Promo Codes & Live Fare Calculator:** Instant server-validated discounts (`TRAVELGO10`, `FIRST500`, `WEEKEND15`) with itemized base fare and 12% GST/platform fee.
- **Complete Booking Lifecycle (CRUD):** Create bookings, inspect printable digital E-Tickets, reschedule/update contact info or special requests, cancel with policy-based refund estimates, and remove cancelled records.
- **Real-Time SNS Notifications:** Automatic alerts for `WELCOME`, `BOOKING_CONFIRMED`, `BOOKING_UPDATED`, `BOOKING_CANCELLED`, and admin `TRAVEL_ADVISORY` broadcasts.
- **Role-Based Access Control:** Separate Traveller and Administrator workflows with salted password hashing (`werkzeug.security`).
- **Admin Operations Console:** Revenue & cancellation KPIs, inventory CRUD (add/edit/delete flights, trains, buses, hotels), all-bookings monitor, SNS advisory broadcaster, and live AWS diagnostics.
- **Dual Mode Architecture:** Runs cleanly against real AWS services via IAM instance profiles **or** offline in persistent Local Demo Mode (`instance/demo_data.json`).

## 4. Technology Stack

| Layer | Technology |
|---|---|
| Backend | Python 3.12, Flask 3, Werkzeug Security, Gunicorn |
| AWS SDK | Boto3, Botocore |
| Frontend | HTML5, Vanilla CSS3, Vanilla JavaScript (Fetch API) |
| Database | Amazon DynamoDB (AWS Mode) / `instance/demo_data.json` (Local Demo Mode) |
| Notifications | Amazon SNS Email Topic (AWS Mode) / Local SNS Simulator (Demo Mode) |
| Security | AWS IAM Roles & EC2 Instance Profile (no hardcoded keys) |
| Hosting | Amazon EC2 (Ubuntu 24.04 / Amazon Linux 2023) |

## 5. Project Folder Structure

```text
/
├── app.py                   # Single-file Flask backend (routes, REST APIs, Boto3, demo store)
├── requirements.txt         # Python dependencies
├── iam-policy.json          # Least-privilege IAM policy for EC2 instance profile
├── .env.example             # Non-secret runtime configuration template
├── .gitignore
├── README.md
│
├── templates/
│   ├── base.html            # Shared navbar, mode chip, footer, toast root
│   ├── index.html           # Editorial hero, 4-mode search dock, destinations, deals
│   ├── search.html          # Dynamic multi-modal search & filter results
│   ├── booking.html         # Seat map / room picker, passenger forms, fare & promos
│   ├── bookings.html        # My Trips CRUD, E-Ticket modal, SNS Alert Log
│   ├── auth.html            # Split-screen Sign In & Registration
│   ├── profile.html         # Traveller profile & SNS email opt-in
│   └── admin.html           # KPIs, inventory CRUD, bookings monitor, SNS broadcast
│
├── static/
│   ├── css/
│   │   └── style.css        # Full responsive design system + print styles
│   ├── js/
│   │   └── script.js        # Shared API client, toasts, modals, search tabs
│   └── images/              # Travel photography assets
│
└── instance/
    └── demo_data.json       # Persistent Local Demo Mode JSON store (auto-created)
```

## 6. Application Architecture

```text
Traveller Browser (HTML5 / CSS3 / JS)
            │
            ▼  HTTP / HTTPS (REST JSON + Server-Rendered Jinja Templates)
┌──────────────────────────────────────────────────────────┐
│                 Amazon EC2 Instance                      │
│   Nginx Reverse Proxy  →  Gunicorn  →  Flask (app.py)    │
│                                                          │
│   Boto3 Default Credential Chain (EC2 IAM Instance Role) │
└────────────────┬───────────────────────────┬─────────────┘
                 │                           │
                 ▼                           ▼
     Amazon DynamoDB (4 Tables)         Amazon SNS Topic
     • travelgo_users                   • travelgo-booking-alerts
     • travelgo_listings                  (Email Subscriptions)
     • travelgo_bookings
     • travelgo_notifications
```

When `TRAVELGO_MODE=demo` (or when `auto` detects no AWS credentials/tables), `TravelGoStorage` cleanly switches to persistent JSON storage at `instance/demo_data.json` and logs simulated SNS deliveries with realistic `MessageId` values.

## 7. DynamoDB Table Design

| Table Name | Partition Key | Sort Key | Global Secondary Index (GSI) | Purpose |
|---|---|---|---|---|
| `travelgo_users` | `user_id` (S) | — | `email-index` (`email` S) | Accounts, salted hashes, role, SNS opt-in |
| `travelgo_listings` | `listing_id` (S) | — | `mode-index` (`mode` S, `price` N) | Flights, trains, buses, hotels & availability |
| `travelgo_bookings` | `user_id` (S) | `booking_id` (S) | `booking-id-index` (`booking_id` S) | Trips, passenger details, seats, fare, refund status |
| `travelgo_notifications` | `user_id` (S) | `notification_id` (S) | — | Audit log of all SNS email alerts |

### AWS CLI Commands to Create Tables (`ap-south-1`)

```bash
export AWS_REGION=ap-south-1

# 1. Users table
aws dynamodb create-table --region $AWS_REGION \
  --table-name travelgo_users \
  --attribute-definitions AttributeName=user_id,AttributeType=S AttributeName=email,AttributeType=S \
  --key-schema AttributeName=user_id,KeyType=HASH \
  --global-secondary-indexes '[
    {"IndexName":"email-index","KeySchema":[{"AttributeName":"email","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}
  ]' \
  --billing-mode PAY_PER_REQUEST

# 2. Listings table
aws dynamodb create-table --region $AWS_REGION \
  --table-name travelgo_listings \
  --attribute-definitions AttributeName=listing_id,AttributeType=S AttributeName=mode,AttributeType=S AttributeName=price,AttributeType=N \
  --key-schema AttributeName=listing_id,KeyType=HASH \
  --global-secondary-indexes '[
    {"IndexName":"mode-index","KeySchema":[{"AttributeName":"mode","KeyType":"HASH"},{"AttributeName":"price","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}
  ]' \
  --billing-mode PAY_PER_REQUEST

# 3. Bookings table
aws dynamodb create-table --region $AWS_REGION \
  --table-name travelgo_bookings \
  --attribute-definitions AttributeName=user_id,AttributeType=S AttributeName=booking_id,AttributeType=S \
  --key-schema AttributeName=user_id,KeyType=HASH AttributeName=booking_id,KeyType=RANGE \
  --global-secondary-indexes '[
    {"IndexName":"booking-id-index","KeySchema":[{"AttributeName":"booking_id","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}
  ]' \
  --billing-mode PAY_PER_REQUEST

# 4. Notifications table
aws dynamodb create-table --region $AWS_REGION \
  --table-name travelgo_notifications \
  --attribute-definitions AttributeName=user_id,AttributeType=S AttributeName=notification_id,AttributeType=S \
  --key-schema AttributeName=user_id,KeyType=HASH AttributeName=notification_id,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST
```

## 8. IAM Role & Least-Privilege Policy

A ready-to-use least-privilege policy is included at [`iam-policy.json`](iam-policy.json).

1. Replace `<ACCOUNT_ID>` in `iam-policy.json` with your 12-digit AWS account ID.
2. Create an IAM policy named `TravelGoAppPolicy` using that JSON document.
3. Create an IAM Role named `TravelGoEC2Role` with trusted entity **EC2**.
4. Attach `TravelGoAppPolicy` to `TravelGoEC2Role`.
5. Attach `TravelGoEC2Role` as the **Instance Profile** on your EC2 instance.

Boto3 automatically retrieves temporary rotating credentials from EC2 Instance Metadata (IMDSv2). **No `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY` are ever hardcoded or stored on disk.**

## 9. Amazon SNS Topic Configuration

```bash
# Create standard SNS topic for booking alerts
aws sns create-topic --region ap-south-1 --name travelgo-booking-alerts

# Subscribe an email recipient (confirm the link sent to inbox)
aws sns subscribe --region ap-south-1 \
  --topic-arn arn:aws:sns:ap-south-1:<ACCOUNT_ID>:travelgo-booking-alerts \
  --protocol email \
  --notification-endpoint traveller@example.com
```

Set the resulting topic ARN in `SNS_TOPIC_ARN`.

## 10. Local Installation Instructions

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

Verify installation:
```bash
python -c "import flask, boto3; print('Flask:', flask.__version__, '| Boto3:', boto3.__version__)"
```

## 11. Running the Application Locally

```bash
source .venv/bin/activate
export TRAVELGO_MODE=demo
export FLASK_SECRET_KEY="$(python3 -c 'import secrets; print(secrets.token_hex(24))')"
python app.py
```

Open **http://127.0.0.1:5000**.

### Seeded Demo Accounts
- **Traveller:** `aarav@travelgo.in` / `Travel@123`
- **Administrator:** `admin@travelgo.in` / `Admin@123`

## 12. AWS EC2 Deployment Steps

1. **Launch EC2 Instance:** Ubuntu 24.04 LTS (`t3.small` or `t3.micro`), attach IAM Instance Profile `TravelGoEC2Role`, configure Security Group allowing TCP `22` (your IP), `80` (HTTP), and `443` (HTTPS).
2. **Install Runtime Dependencies:**
   ```bash
   sudo apt-get update && sudo apt-get install -y python3-venv python3-pip nginx git
   ```
3. **Clone / Upload Travel Go** to `/opt/travelgo`, create `.venv`, and install `requirements.txt`.
4. **Configure Non-Secret Environment File** (`/etc/travelgo.env`):
   ```ini
   TRAVELGO_MODE=aws
   AWS_REGION=ap-south-1
   DYNAMODB_USERS_TABLE=travelgo_users
   DYNAMODB_LISTINGS_TABLE=travelgo_listings
   DYNAMODB_BOOKINGS_TABLE=travelgo_bookings
   DYNAMODB_NOTIFICATIONS_TABLE=travelgo_notifications
   SNS_TOPIC_ARN=arn:aws:sns:ap-south-1:<ACCOUNT_ID>:travelgo-booking-alerts
   FLASK_SECRET_KEY=<LONG_RANDOM_SECRET>
   ```
5. **Create `systemd` Service** (`/etc/systemd/system/travelgo.service`):
   ```ini
   [Unit]
   Description=Travel Go Flask Application
   After=network.target

   [Service]
   User=ubuntu
   WorkingDirectory=/opt/travelgo
   EnvironmentFile=/etc/travelgo.env
   ExecStart=/opt/travelgo/.venv/bin/gunicorn --workers 3 --bind 127.0.0.1:5000 app:app
   Restart=always

   [Install]
   WantedBy=multi-user.target
   ```
   ```bash
   sudo systemctl daemon-reload
   sudo systemctl enable --now travelgo
   ```
6. **Configure Nginx Reverse Proxy** (`/etc/nginx/sites-available/travelgo`):
   ```nginx
   server {
       listen 80;
       server_name _;

       location / {
           proxy_pass http://127.0.0.1:5000;
           proxy_set_header Host $host;
           proxy_set_header X-Real-IP $remote_addr;
           proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
           proxy_set_header X-Forwarded-Proto $scheme;
       }
   }
   ```
   ```bash
   sudo ln -s /etc/nginx/sites-available/travelgo /etc/nginx/sites-enabled/
   sudo rm -f /etc/nginx/sites-enabled/default
   sudo nginx -t && sudo systemctl reload nginx
   ```

## 13. Environment Variable Configuration

| Variable | Default | Purpose |
|---|---|---|
| `TRAVELGO_MODE` | `demo` | `demo`, `aws`, or `auto` |
| `AWS_REGION` | `ap-south-1` | Target AWS region |
| `DYNAMODB_USERS_TABLE` | `travelgo_users` | Users DynamoDB table name |
| `DYNAMODB_LISTINGS_TABLE` | `travelgo_listings` | Listings DynamoDB table name |
| `DYNAMODB_BOOKINGS_TABLE` | `travelgo_bookings` | Bookings DynamoDB table name |
| `DYNAMODB_NOTIFICATIONS_TABLE` | `travelgo_notifications` | Notifications DynamoDB table name |
| `SNS_TOPIC_ARN` | `""` | SNS topic ARN for email alerts |
| `FLASK_SECRET_KEY` | dev fallback | Flask session signing secret |
| `PORT` | `5000` | Server port |

## 14. Testing Instructions

Run automated verification against the running local server:
- Confirm `GET /api/health` and `GET /api/status` return HTTP 200.
- Verify all pages (`/`, `/search`, `/book/FLT-101`, `/auth`, `/bookings`, `/profile`, `/admin`) load cleanly.
- Test registration → login → search & filter → promo validation → seat selection & booking → update/reschedule → cancellation with refund → delete cancelled record → persistence across restart.
- Verify AWS mode readiness via `/api/status` and `iam-policy.json` validation.

> **Note:** Local Demo Mode tests do not hit live AWS resources. Real DynamoDB and SNS integration require deploying with the IAM role, tables, and SNS topic above.
