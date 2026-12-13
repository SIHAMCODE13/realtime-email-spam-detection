import csv, random
from datetime import datetime, timedelta

random.seed(42)

SPAM_SUBJECTS = [
    "Congratulations! You won {prize}", "Free {prize} waiting for you",
    "Urgent: claim your {prize} now", "Limited offer: {discount}% off everything",
    "Make ${money} per day from home", "Your account is suspended, verify now",
    "Cheap meds online, no prescription", "Exclusive deal just for you",
    "Lottery winner notification", "Act now and get {prize}",
]
SPAM_BODIES = [
    "Click here to claim your free {prize} before it expires. Limited time offer, act now!",
    "You have been selected to receive {prize}. Send your bank details to confirm the transfer of ${money}.",
    "Earn ${money} weekly with no experience. Guaranteed income, just click the link and register today!",
    "Buy now and save {discount}% on all products. Free shipping, no risk, money back guarantee!!!",
    "Your account has been compromised. Verify your password immediately at this secure link or lose access.",
    "Congratulations winner! Claim your {prize} today. Call now, this is a once in a lifetime opportunity.",
    "Lose weight fast with this miracle pill. Order now and get {discount}% discount plus free bonus.",
    "Dear friend, I am a prince and I need your help to transfer ${money}. You will receive a big commission.",
]
HAM_SUBJECTS = [
    "Meeting {day} at {hour}h", "Project {project} status update",
    "Invoice for {month}", "Lunch tomorrow?", "Report on {project}",
    "Schedule for the team workshop", "Question about the course {project}",
    "Minutes of the {day} meeting", "Please review the document",
    "Reminder: deadline for {project}",
]
HAM_BODIES = [
    "Hi team, our meeting is scheduled on {day} at {hour}h in the main room. Please bring the {project} report.",
    "Hello, please find attached the invoice for {month}. Let me know if you have any questions.",
    "Dear professor, I would like to ask a question about the {project} assignment. Could we talk tomorrow?",
    "Thanks for your email. I reviewed the document and added a few comments for the {project} project.",
    "Hi, are you free for lunch tomorrow? We can discuss the planning of the {project} deliverables.",
    "The deadline for {project} has been moved to {day}. Please update your schedule accordingly.",
    "Attached are the minutes of the last meeting. Please confirm your availability for {day} at {hour}h.",
    "Good morning, the server maintenance will take place on {day}. Please save your work before {hour}h.",
]
PRIZES = ["iPhone", "laptop", "gift card", "cash prize", "vacation", "car", "bitcoin"]
DAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday"]
MONTHS = ["January", "February", "March", "April", "May", "June", "July"]
PROJECTS = ["Alpha", "BigData", "Atlas", "Phoenix", "Cloud", "Mobile", "Kafka"]
NOISE = ["please", "today", "now", "thanks", "regards", "info", "hello", "update", "team", "offer"]

def fill(t):
    return t.format(prize=random.choice(PRIZES), discount=random.choice([10, 30, 50, 70, 90]),
                    money=random.choice([100, 500, 1000, 5000, 10000]), day=random.choice(DAYS),
                    hour=random.randint(8, 18), month=random.choice(MONTHS),
                    project=random.choice(PROJECTS))

def make_row(i, label):
    if label == "Spam":
        subj, body = fill(random.choice(SPAM_SUBJECTS)), fill(random.choice(SPAM_BODIES))
    else:
        subj, body = fill(random.choice(HAM_SUBJECTS)), fill(random.choice(HAM_BODIES))
    # bruit : quelques mots aléatoires pour rendre les emails variés
    body += " " + " ".join(random.choices(NOISE, k=random.randint(0, 5)))
    date = datetime(2026, 1, 1) + timedelta(minutes=random.randint(0, 500000))
    return [i, subj, body, date.strftime("%Y-%m-%d %H:%M:%S"), label]

def write(path, n, start_id=1):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["id", "subject", "content", "date", "label"])
        rows = [make_row(0, "Spam" if k % 2 == 0 else "Ham") for k in range(n)]
        random.shuffle(rows)
        for i, r in enumerate(rows, start_id):
            r[0] = i
            w.writerow(r)

if __name__ == "__main__":
    write("data/emails.csv", 10000)              # entraînement
    write("data/emails_test.csv", 200, 100001)   # flux Kafka
    print("Fichiers générés dans data/")