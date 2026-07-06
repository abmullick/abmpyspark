import smtplib
from email.message import EmailMessage

def send_local_email():
    # 1. Create the email message
    msg = EmailMessage()
    msg['Subject'] = "Local Server Test"
    msg['From'] = "python-test@localhost"
    msg['To'] = "sbmullick@gmail.com"
    
    # Email body
    msg.set_content("""\
    Hello,
    
    This email was routed through the local Python SMTP debugging server!
    
    Best regards,
    Local Script
    """)

    # 2. Connect to the local SMTP server and send the email
    try:
        # Connect to localhost on port 1025
        with smtplib.SMTP('localhost', 1025) as server:
            server.send_message(msg)
            
        print("Success! Check the terminal where your local SMTP server is running to see the email output.")
        
    except ConnectionRefusedError:
        print("Connection refused. Please make sure the local Python SMTP server is running on port 1025.")
    except Exception as e:
        print(f"An error occurred: {e}")

if __name__ == "__main__":
    send_local_email()