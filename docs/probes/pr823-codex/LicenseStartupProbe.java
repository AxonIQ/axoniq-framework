/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

import java.util.ServiceLoader;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;

public class LicenseStartupProbe {
    public static void main(String[] args) throws Exception {
        String templateName = args[0].equals("af4")
                ? "org.axonframework.extensions.mongo.DefaultMongoTemplate"
                : "io.axoniq.framework.mongo.DefaultMongoTemplate";
        try (MongoClient client = MongoClients.create("mongodb://localhost:27017")) {
            Object builder = Class.forName(templateName).getMethod("builder").invoke(null);
            builder.getClass().getMethod("mongoDatabase", MongoClient.class).invoke(builder, client);
            Object template = builder.getClass().getMethod("build").invoke(builder);
            System.out.println("TEMPLATE_CONSTRUCTED=" + template.getClass().getName());
        }
        try {
            Class<?> addonType = Class.forName("io.axoniq.license.entitlement.AxoniqAddon");
            for (Object addon : ServiceLoader.load(addonType)) {
                System.out.println("DETECTED_ADDON=" + addonType.getMethod("identifier").invoke(addon));
            }
            if (args.length > 1 && args[1].equals("initialize")) {
                Class.forName("io.axoniq.license.entitlement.EntitlementManager")
                     .getField("INSTANCE").get(null);
                System.out.println("MANAGER_INITIALIZED=" + java.time.Instant.now());
                Thread.sleep(70_000);
                System.out.println("SURVIVED_70_SECONDS");
            }
        } catch (ClassNotFoundException e) {
            System.out.println("NO_ENTITLEMENT_DEPENDENCY");
        }
    }
}
