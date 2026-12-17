// Use .apex files to store anonymous Apex.
// You can execute anonymous Apex in VS Code by selecting the
//     apex text and running the command:
//     SFDX: Execute Anonymous Apex with Currently Selected Text
// You can also execute the entire file by running the command:
//     SFDX: Execute Anonymous Apex with Editor Contents

List<Contact> sampleContacts = new List<Contact>{
    new Contact(
        FirstName = 'Alice',
        LastName = 'Johnson',
        Email = 'alice.johnson@example.com',
        Phone = '+1-555-0101',
        Customer_Tier__c = 'VIP'
    ),
    new Contact(
        FirstName = 'Bob',
        LastName = 'Smith',
        Email = 'bob.smith@example.com',
        Phone = '+44-20-7946-0958',
        Customer_Tier__c = 'STANDARD'
    ),
    new Contact(
        FirstName = 'Carol',
        LastName = 'Williams',
        Email = 'carol.williams@example.com',
        Phone = '+375-29-123-45-67',
        Customer_Tier__c = 'VIP'
    ),
    new Contact(
        FirstName = 'Will',
        LastName = 'BeQuarantined',
        Email = 'will.quarantined@example.com',
        Phone = '555-INVALID-00',
        Customer_Tier__c = 'STANDARD'
    )
};

insert sampleContacts;
System.debug('Inserted ' + sampleContacts.size() + ' sample contacts (including 1 invalid phone record for quarantine testing).');
