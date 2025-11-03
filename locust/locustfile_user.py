from locust import HttpUser, task, between
import uuid # Import to generate unique user data

# --- Using between(1, 3) is good for simulating user think time ---
class UserTests(HttpUser):
    wait_time = between(1, 3)
    
    # Store data needed for subsequent requests
    # Use a dictionary to store a unique user ID for this locust
    user_data = {} 

    # The @task decorator requires the full path including the router prefix
    @task(5) 
    def register_user(self):
        # Generate a unique username and email for each virtual user
        user_id = str(uuid.uuid4())
        
        # NOTE: Using a 'name' attribute in the post call groups results correctly in the UI
        self.client.post(
            "/user/register", 
            json={
                "name": f"testuser_{user_id}", 
                "email": f"testuser_{user_id}@example.com", 
                "password": "testpassword123"
            }, 
            name="/user/register" # Groups all results under this name
        )
        
        # Store data for the next task
        self.user_data['email'] = f"testuser_{user_id}@example.com"
        self.user_data['password'] = "testpassword123"


    @task(1)
    def login_user(self):
        # Check if user data exists from a successful register call or a setup function
        if not self.user_data:
             # Skip if registration hasn't run yet or failed setup
             return 

        self.client.post(
            "/user/login", 
            json={
                "email": self.user_data.get('email', 'grewal@example.com'), 
                "password": self.user_data.get('password', 'mySecurePassword123')
            },
            name="/user/login" # Groups all results under this name
        )