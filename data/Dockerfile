# Use Nginx to serve static files
FROM nginx:alpine

# Set working directory to Nginx’s default static file location
WORKDIR /usr/share/nginx/html

# Remove default content
RUN rm -rf ./*

# Remove default Nginx configs
RUN rm -rf /etc/nginx/conf.d/*

# Copy JSON data files into the container
COPY . .

# Copy the custom Nginx configuration file
COPY nginx.conf /etc/nginx/conf.d/default.conf

# Ensure correct file permissions
RUN chmod 644 /etc/nginx/conf.d/default.conf


# Expose port 8000 for serving the files
EXPOSE 80 443


# Start Nginx
CMD ["nginx", "-g", "daemon off;"]
