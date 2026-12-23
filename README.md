# Travel Go — Unified Multi-Modal Travel Booking Platform on AWS

**Travel Go** is a cloud-ready full-stack booking platform built with **Python (Flask)**, **Boto3**, **Amazon DynamoDB**, **Amazon SNS**, **AWS IAM Roles**, and **Amazon EC2**. It unifies **Flights, Trains, Buses, and Hotels** inside one responsive web application with instant booking alerts and a persistent **Local Demo Mode** for offline development.

---


## Application Preview

![Travel Go Homepage](./static/images/image.png)

*Travel Go — Unified Multi-Modal Travel Booking Platform*


---

## 1. Project Overview

Travel Go eliminates the friction of juggling separate portals for transportation and accommodation. Travellers can search all four modes from a single interface, select exact seats or hotel room categories, apply promo codes, print digital e-tickets, reschedule dates, cancel trips with automatic refund estimation, and receive real-time notifications on every booking lifecycle event.

## 2. Problem Statement

Travellers often have to use separate websites to book buses, trains, flights, and hotels, which makes planning slow and confusing, and they rarely get instant updates when a booking is confirmed or cancelled.

Travel services also need a system that scales with demand and keeps user data secure.

Travel Go solves this with a unified cloud booking platform on AWS using DynamoDB for scalable storage, SNS for real-time email alerts, IAM instance profiles for least-privilege access, and EC2 for hosting.

## 3. Key Features

- **Unified Multi-Modal Search:** Search and filter Flights, Trains, Buses, and Hotels by origin, destination, date, guests, fare ceiling, rating, keyword, and sort order.
- **Interactive Seat & Room Selection:** Live seat grid for flights, trains, and buses (prevents double-booking of confirmed seats) and tiered room category picker for hotels.
- **Promo Codes & Live Fare Calculator:** Instant server-validated discounts (`TRAVELGO10`, `FIRST500`, `WEEKEND15`) with itemized base fare and 12% GST/platform fee.
- **Complete Booking Lifecycle (CRUD):** Create bookings, inspect printable digital E-Tickets, reschedule/update contact information or special requests, cancel with policy-based refund estimates, and remove cancelled records.
- **Real-Time SNS Notifications:** Automatic alerts for `WELCOME`, `BOOKING_CONFIRMED`, `BOOKING_UPDATED`, `BOOKING_CANCELLED`, and admin `TRAVEL_ADVISORY` broadcasts.
- **Role-Based Access Control:** Separate Traveller and Administrator workflows with salted password hashing using `werkzeug.security`.
- **Admin Operations Console:** Revenue and cancellation KPIs, inventory CRUD (add/edit/delete flights, trains, buses, hotels), all-bookings monitor, SNS advisory broadcaster, and live AWS diagnostics.
- **Dual Mode Architecture:** Runs against real AWS services via IAM instance profiles or offline in persistent Local Demo Mode (`instance/demo_data.json`).

## 4. Technology Stack

| Layer         | Technology                                                               |
| ------------- | ------------------------------------------------------------------------ |
| Backend       | Python 3.12, Flask 3, Werkzeug Security, Gunicorn                        |
| AWS SDK       | Boto3, Botocore                                                          |
| Frontend      | HTML5, Vanilla CSS3, Vanilla JavaScript (Fetch API)                      |
| Database      | Amazon DynamoDB (AWS Mode) / `instance/demo_data.json` (Local Demo Mode) |
| Notifications | Amazon SNS Email Topic (AWS Mode) / Local SNS Simulator (Demo Mode)      |
| Security      | AWS IAM Roles & EC2 Instance Profile (no hardcoded keys)                 |
| Hosting       | Amazon EC2 (Ubuntu 24.04 / Amazon Linux 2023)                            |

## 5. Project Folder Structure

```text
/
├── app.py
├── requirements.txt
├── iam-policy.json
├── .env.example
├── .gitignore
├── README.md
│
├── templates/
│   ├── base.html
│   ├── index.html
│   ├── search.html
│   ├── booking.html
│   ├── bookings.html
│   ├── auth.html
│   ├── profile.html
│   └── admin.html
│
├── static/
│   ├── css/
│   │   └── style.css
│   ├── js/
│   │   └── script.js
│   └── images/
│
├── docs/
│   └── screenshots/
│       └── travel-go-homepage.png
│
└── instance/
    └── demo_data.json
```

## 6. Application Architecture

```text
Traveller Browser (HTML5 / CSS3 / JavaScript)
                    |
                    | HTTP / HTTPS
                    | REST JSON + Jinja Templates
                    v
┌─────────────────────────────────────────────────────┐
│                  Amazon EC2 Instance                │
│                                                     │
│       Nginx Reverse Proxy                           │
│                  |                                  │
│               Gunicorn                              │
│                  |                                  │
│               Flask (app.py)                        │
│                  |                                  │
│       Boto3 Default Credential Chain                │
│       (EC2 IAM Instance Role)                       │
└──────────────────┬──────────────────┬───────────────┘
                   |                  |
                   v                  v
          Amazon DynamoDB       Amazon SNS Topic
          (4 Tables)             (Email Alerts)
                   |                  |
          ┌────────┴────────┐         |
          |                |         |
       Users            Listings   Booking Notifications
       Bookings         Notifications
```

When `TRAVELGO_MODE=demo` (or when `auto` detects no AWS credentials/tables), `TravelGoStorage` switches to persistent JSON storage at `instance/demo_data.json` and logs simulated SNS deliveries with realistic `MessageId` values.

## 7. DynamoDB Table Design

| Table Name               | Partition Key    | Sort Key              | Global Secondary Index (GSI)        | Purpose                                              |
| ------------------------ | ---------------- | --------------------- | ----------------------------------- | ---------------------------------------------------- |
| `travelgo_users`         | `user_id` (S)    | —                     | `email-index` (`email` S)           | Accounts, salted hashes, role, SNS opt-in            |
| `travelgo_listings`      | `listing_id` (S) | —                     | `mode-index` (`mode` S, `price` N)  | Flights, trains, buses, hotels and availability      |
| `travelgo_bookings`      | `user_id` (S)    | `booking_id` (S)      | `booking-id-index` (`booking_id` S) | Trips, passenger details, seats, fare, refund status |
| `travelgo_notifications` | `user_id` (S)    | `notification_id` (S) | —                                   | Audit log of all SNS email alerts                    |

### AWS CLI Commands to Create Tables (`ap-south-1`)

Set the AWS region:

```bash
export AWS_REGION=ap-south-1
```

**1. Users Table**

```bash
aws dynamodb create-table --region $AWS_REGION \
  --table-name travelgo_users \
  --attribute-definitions \
    AttributeName=user_id,AttributeType=S \
    AttributeName=email,AttributeType=S \
  --key-schema AttributeName=user_id,KeyType=HASH \
  --global-secondary-indexes '[
    {
      "IndexName":"email-index",
      "KeySchema":[{"AttributeName":"email","KeyType":"HASH"}],
      "Projection":{"ProjectionType":"ALL"}
    }
  ]' \
  --billing-mode PAY_PER_REQUEST
```

**2. Listings Table**

```bash
aws dynamodb create-table --region $AWS_REGION \
  --table-name travelgo_listings \
  --attribute-definitions \
    AttributeName=listing_id,AttributeType=S \
    AttributeName=mode,AttributeType=S \
    AttributeName=price,AttributeType=N \
  --key-schema AttributeName=listing_id,KeyType=HASH \
  --global-secondary-indexes '[
    {
      "IndexName":"mode-index",
      "KeySchema":[
        {"AttributeName":"mode","KeyType":"HASH"},
        {"AttributeName":"price","KeyType":"RANGE"}
      ],
      "Projection":{"ProjectionType":"ALL"}
    }
  ]' \
  --billing-mode PAY_PER_REQUEST
```

**3. Bookings Table**

```bash
aws dynamodb create-table --region $AWS_REGION \
  --table-name travelgo_bookings \
  --attribute-definitions \
    AttributeName=user_id,AttributeType=S \
    AttributeName=booking_id,AttributeType=S \
  --key-schema \
    AttributeName=user_id,KeyType=HASH \
    AttributeName=booking_id,KeyType=RANGE \
  --global-secondary-indexes '[
    {
      "IndexName":"booking-id-index",
      "KeySchema":[{"AttributeName":"booking_id","KeyType":"HASH"}],
      "Projection":{"ProjectionType":"ALL"}
    }
  ]' \
  --billing-mode PAY_PER_REQUEST
```

**4. Notifications Table**

```bash
aws dynamodb create-table --region $AWS_REGION \
  --table-name travelgo_notifications \
  --attribute-definitions \
    AttributeName=user_id,AttributeType=S \
    AttributeName=notification_id,AttributeType=S \
  --key-schema \
    AttributeName=user_id,KeyType=HASH \
    AttributeName=notification_id,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST
```

## 8. IAM Role & Least-Privilege Policy

A ready-to-use least-privilege policy is included in `iam-policy.json`.

1. Replace `<ACCOUNT_ID>` in `iam-policy.json` with your 12-digit AWS account ID.
2. Create an IAM policy named `TravelGoAppPolicy` using that JSON document.
3. Create an IAM Role named `TravelGoEC2Role` with trusted entity **EC2**.
4. Attach `TravelGoAppPolicy` to `TravelGoEC2Role`.
5. Attach `TravelGoEC2Role` as the **Instance Profile** on your EC2 instance.

Boto3 automatically retrieves temporary rotating credentials from EC2 Instance Metadata (IMDSv2).

**No `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY` are hardcoded or stored on disk.**

## 9. Amazon SNS Topic Configuration

Create a standard SNS topic for booking alerts:

```bash
aws sns create-topic \
  --region ap-south-1 \
  --name travelgo-booking-alerts
```

Subscribe an email recipient:

```bash
aws sns subscribe \
  --region ap-south-1 \
  --topic-arn arn:aws:sns:ap-south-1:<ACCOUNT_ID>:travelgo-booking-alerts \
  --protocol email \
  --notification-endpoint traveller@example.com
```

Confirm the subscription using the confirmation link sent to the email inbox.

Set the resulting topic ARN in `SNS_TOPIC_ARN`.

## 10. Local Installation Instructions

Clone the repository:

```bash
git clone <YOUR_GITHUB_REPOSITORY_URL>
cd Travel-Go
```

Create and activate a Python virtual environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
```

Install dependencies:

```bash
pip install --upgrade pip
pip install -r requirements.txt
```

Verify installation:

```bash
python -c "import flask, boto3; print('Flask:', flask.__version__, '| Boto3:', boto3.__version__)"
```

## 11. Running the Application Locally

Activate the virtual environment:

```bash
source .venv/bin/activate
```

Configure Local Demo Mode:

```bash
export TRAVELGO_MODE=demo
export FLASK_SECRET_KEY="$(python3 -c 'import secrets; print(secrets.token_hex(24))')"
```

Start the application:

```bash
python app.py
```

Open the application in your browser:

```text
http://127.0.0.1:5000
```

### Seeded Demo Accounts

| Role          | Email               | Password     |
| ------------- | ------------------- | ------------ |
| Traveller     | `aarav@travelgo.in` | `Travel@123` |
| Administrator | `admin@travelgo.in` | `Admin@123`  |

*These are demo credentials. Change or disable them before production deployment.*

## 12. AWS EC2 Deployment Steps

### Step 1: Launch EC2 Instance

Launch an Ubuntu 24.04 LTS instance (`t3.small` or `t3.micro`).

Attach the IAM Instance Profile `TravelGoEC2Role`.

Configure the Security Group to allow:

| Port | Protocol | Purpose            |
| ---- | -------- | ------------------ |
| 22   | TCP      | SSH (your IP only) |
| 80   | TCP      | HTTP               |
| 443  | TCP      | HTTPS              |

### Step 2: Install Runtime Dependencies

```bash
sudo apt-get update

sudo apt-get install -y \
  python3-venv \
  python3-pip \
  nginx \
  git
```

### Step 3: Clone / Upload Travel Go

Upload or clone the project into:

```bash
/opt/travelgo
```

Create the virtual environment and install dependencies:

```bash
cd /opt/travelgo

python3 -m venv .venv

source .venv/bin/activate

pip install -r requirements.txt
```

### Step 4: Configure Environment Variables

Create `/etc/travelgo.env`:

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

Protect the environment file:

```bash
sudo chmod 600 /etc/travelgo.env
```

### Step 5: Create systemd Service

Create:

`/etc/systemd/system/travelgo.service`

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

Enable and start the service:

```bash
sudo systemctl daemon-reload

sudo systemctl enable --now travelgo
```

Check the service:

```bash
sudo systemctl status travelgo
```

### Step 6: Configure Nginx Reverse Proxy

Create:

`/etc/nginx/sites-available/travelgo`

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

Enable the configuration:

```bash
sudo ln -s /etc/nginx/sites-available/travelgo /etc/nginx/sites-enabled/

sudo rm -f /etc/nginx/sites-enabled/default

sudo nginx -t

sudo systemctl reload nginx
```

For production HTTPS, configure a valid TLS certificate and redirect HTTP traffic to HTTPS.

## 13. Environment Variable Configuration

| Variable                       | Default                  | Purpose                        |
| ------------------------------ | ------------------------ | ------------------------------ |
| `TRAVELGO_MODE`                | `demo`                   | `demo`, `aws`, or `auto`       |
| `AWS_REGION`                   | `ap-south-1`             | Target AWS region              |
| `DYNAMODB_USERS_TABLE`         | `travelgo_users`         | Users DynamoDB table           |
| `DYNAMODB_LISTINGS_TABLE`      | `travelgo_listings`      | Listings DynamoDB table        |
| `DYNAMODB_BOOKINGS_TABLE`      | `travelgo_bookings`      | Bookings DynamoDB table        |
| `DYNAMODB_NOTIFICATIONS_TABLE` | `travelgo_notifications` | Notifications DynamoDB table   |
| `SNS_TOPIC_ARN`                | Empty                    | SNS topic ARN for email alerts |
| `FLASK_SECRET_KEY`             | Development fallback     | Flask session signing secret   |
| `PORT`                         | `5000`                   | Server port                    |

## 14. Testing Instructions

Run automated verification against the running local server.

### Application Health Checks

- Confirm `GET /api/health` returns HTTP 200.
- Confirm `GET /api/status` returns HTTP 200.
- Verify all application pages load correctly.

### Application Pages

| Page            | Route           |
| --------------- | --------------- |
| Home            | `/`             |
| Search          | `/search`       |
| Booking         | `/book/FLT-101` |
| Authentication  | `/auth`         |
| My Bookings     | `/bookings`     |
| Profile         | `/profile`      |
| Admin Dashboard | `/admin`        |

### Booking Workflow Testing

Test the complete booking lifecycle:

1. Register a new traveller account.
2. Sign in using the registered account.
3. Search for flights, trains, buses, and hotels.
4. Apply search filters and sorting.
5. Validate promotional codes.
6. Select seats or hotel room categories.
7. Complete a booking.
8. Inspect and print the digital E-Ticket.
9. Update passenger contact information or special requests.
10. Reschedule the booking.
11. Cancel the booking and verify refund estimation.
12. Delete the cancelled booking record.
13. Restart the application and verify data persistence.

### AWS Integration Testing

- Verify AWS mode readiness using `/api/status`.
- Confirm DynamoDB table connectivity.
- Verify SNS topic configuration.
- Confirm email subscription.
- Validate IAM policy permissions.
- Test booking notifications using the EC2 IAM Instance Profile.

> **Note:** Local Demo Mode tests do not interact with live AWS resources. Real DynamoDB and SNS integration require deployment with the appropriate IAM role, tables, and SNS topic.

---

## 15. Future Enhancements

Potential improvements for future versions include:

- Payment gateway integration.
- Google Maps integration for travel routes.
- QR-code-based digital tickets.
- Advanced analytics and reporting.
- Multi-language support.
- Mobile application integration.
- AI-powered travel recommendations.

## 16. Author & Project Information

**Project Name:** Travel Go

**Project Type:** Full-Stack Cloud-Based Travel Booking Platform

**Backend:** Python Flask

**Cloud Platform:** Amazon Web Services (AWS)

**Database:** Amazon DynamoDB

**Notifications:** Amazon SNS

**Deployment:** Amazon EC2

**Project Members:**

                     CH.ABHINAY(25AK1A0401)
                     
                     T.BHARANI(25AK1A0419)
                     
                     K.BHAVANA(25AK1A0421)
                     
                     K.HASINI(25AK1A0455)
                     
                     T.S.C.JATHIN VENKAT(25AK1A0466)
                  
**project group number:** 3rd group
---

\<p align="center">   \<strong>Travel Go — Every journey, booked from one quiet place.\</strong> \</p>

