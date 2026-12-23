<img width="1920" height="1080" alt="image" src="https://github.com/user-attachments/assets/0ebf5b68-cd23-4b7b-ba15-3257911a1aff" /># Travel Go — Unified Multi-Modal Travel Booking Platform on AWS

**Travel Go** is a cloud-ready full-stack booking platform built with **Python (Flask)**, **Boto3**, **Amazon DynamoDB**, **Amazon SNS**, **AWS IAM Roles**, and **Amazon EC2**. It unifies **Flights, Trains, Buses, and Hotels** inside one responsive web application with instant booking alerts and a persistent **Local Demo Mode** for offline development.

---

## Application Preview

<p align="center">
  <img src="docs/screenshots/travel-go-homepage.png" alt="Travel Go Homepage" width="100%">
</p>

<p align="center">
  <em>Travel Go — Unified Multi-Modal Travel Booking Platform</em>
</p>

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
├── app.py
├── requirements.txt
├── iam-policy.json
├── .env.example
├── .gitignore
├── README
