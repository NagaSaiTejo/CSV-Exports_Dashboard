FROM node:20-alpine

# Install curl for healthcheck
RUN apk --no-cache add curl

WORKDIR /app

# Copy package files
COPY package*.json ./

# Install dependencies
RUN npm install

# Copy application source code
COPY . .

# Ensure exports directory exists
RUN mkdir -p exports

# Create a non-root user for security
RUN chown -R node:node /app
USER node

# Expose port
EXPOSE 8080

# Start the application
CMD ["npm", "start"]
