# Aerospike Node.js CRUD Backend

This project is a Node.js backend API that provides CRUD (Create, Read, Update, Delete) operations for Aerospike using Express.js and the Aerospike Node.js client.

## Features
- RESTful API endpoints for CRUD operations
- Aerospike database integration
- Configuration via environment variables
- Basic error handling

## Prerequisites
- Node.js (v16 or higher recommended)
- Aerospike server (local or remote)

## Setup
1. Clone this repository or copy the project files.
2. Install dependencies:
   ```sh
   npm install
   ```
3. Configure environment variables in a `.env` file (see `.env.example`).
4. Start the server:
   ```sh
   npm start
   ```

## API Endpoints
- `POST   /records`      - Create a new record
- `GET    /records/:key` - Get a record by key
- `PUT    /records/:key` - Update a record by key
- `DELETE /records/:key` - Delete a record by key

## Environment Variables
- `AEROSPIKE_HOST` (default: `localhost`)
- `AEROSPIKE_PORT` (default: `3000`)
- `AEROSPIKE_NAMESPACE` (default: `test`)
- `AEROSPIKE_SET` (default: `demo`)
- `PORT` (default: `8080`)

## License
MIT
