# نقاطي — منصة المكافآت والألعاب

منصة عربية للمكافآت والألعاب التنافسية، مبنية باستخدام React وExpress وtRPC وDrizzle.

## أوامر المشروع

- `pnpm dev`: تشغيل خادم التطوير، مع دعم متغير `PORT`.
- `pnpm build` / `pnpm start`: بناء وتشغيل نسخة الإنتاج.
- `pnpm db:migrate`: تطبيق ترحيلات قاعدة البيانات.
- `pnpm check` / `pnpm test`: فحص TypeScript والاختبارات.

## النشر على Render

المشروع مجهز بملف `render.yaml` وDockerfile. راجع [RENDER_DEPLOYMENT.md](./RENDER_DEPLOYMENT.md) لإعداد خدمة Render والمتغيرات السرية وقاعدة MySQL الخارجية المطلوبة.

## ملاحظات الأمان

لا تُحفظ قيم الأسرار أو سلاسل الاتصال داخل المستودع. يجب إدخالها في Render Environment Variables. ملف `server/_core/publicConfig.ts` يحدد القيم العامة فقط، بينما تبقى المفاتيح الخاصة في الخادم.
